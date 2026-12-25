package avro

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"

	"github.com/modern-go/reflect2"
)

// UnionConverter to handle Avro Union's in a type-safe way.
type UnionConverter interface {
	// FromAny payload decode into any of the mentioned types in the Union.
	FromAny(payload any) error
	// ToAny from the Union struct
	ToAny() (any, error)
}

func createDecoderOfUnion(d *decoderContext, schema *UnionSchema, typ reflect2.Type) ValDecoder {
	switch typ.Kind() {
	case reflect.Map:
		if typ.(reflect2.MapType).Key().Kind() != reflect.String ||
			typ.(reflect2.MapType).Elem().Kind() != reflect.Interface {
			break
		}
		return decoderOfMapUnion(d, schema, typ)
	case reflect.Slice:
		if !schema.Nullable() {
			break
		}
		return decoderOfNullableUnion(d, schema, typ)
	case reflect.Pointer:
		if typ.Implements(unionConverterType) {
			return decoderOfUnionConverterCodec(d, schema, typ)
		}

		if !schema.Nullable() {
			break
		}
		return decoderOfNullableUnion(d, schema, typ)
	case reflect.Interface:
		if _, ok := typ.(*reflect2.UnsafeIFaceType); !ok {
			dec, err := decoderOfResolvedUnion(d, schema, typ)
			if err != nil {
				return &errorDecoder{err: fmt.Errorf("avro: problem resolving decoder for Avro %s: %w", schema.Type(), err)}
			}
			return dec
		}
	case reflect.Struct:
		// A struct held by value is decoded in place. It must not go through
		// a decoder for *T, which would take the struct's first word for the
		// pointer.
		if reflect2.PtrTo(typ).Implements(unionConverterType) {
			return decoderOfUnionConverterCodec(d, schema, typ)
		}
		if !schema.Nullable() {
			break
		}
		return decoderOfNullableUnion(d, schema, typ)
	}

	return &errorDecoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
}

var unionConverterType = reflect2.Type2(reflect.TypeFor[UnionConverter]())

func createEncoderOfUnion(e *encoderContext, schema *UnionSchema, typ reflect2.Type) ValEncoder {
	switch typ.Kind() {
	case reflect.Map:
		if typ.(reflect2.MapType).Key().Kind() != reflect.String ||
			typ.(reflect2.MapType).Elem().Kind() != reflect.Interface {
			break
		}
		return encoderOfMapUnion(e, schema, typ)
	case reflect.Slice:
		if !schema.Nullable() {
			break
		}
		return encoderOfNullableUnion(e, schema, typ)
	case reflect.Pointer:
		if typ.Implements(unionConverterType) {
			return encoderOfUnionConverterCodec(e, schema, typ)
		}

		if !schema.Nullable() {
			break
		}
		return encoderOfNullableUnion(e, schema, typ)
	}

	return encoderOfResolverUnion(e, schema, typ)
}

func decoderOfMapUnion(d *decoderContext, union *UnionSchema, typ reflect2.Type) ValDecoder {
	mapType := typ.(*reflect2.UnsafeMapType)

	typeDecs := make([]ValDecoder, len(union.Types()))
	for i, s := range union.Types() {
		if s.Type() == Null {
			continue
		}
		typeDecs[i] = newEfaceDecoder(d, s)
	}

	return &mapUnionDecoder{
		cfg:      d.cfg,
		schema:   union,
		mapType:  mapType,
		elemType: mapType.Elem(),
		typeDecs: typeDecs,
	}
}

type mapUnionDecoder struct {
	cfg      *frozenConfig
	schema   *UnionSchema
	mapType  *reflect2.UnsafeMapType
	elemType reflect2.Type
	typeDecs []ValDecoder
}

func (d *mapUnionDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	idx, resSchema := getUnionSchema(d.schema, r)
	if resSchema == nil {
		return
	}

	// The map names the one branch decoded, so it starts afresh: a reused
	// map holds the previous message's branch. A null leaves no map.
	if resSchema.Type() == Null {
		*(*unsafe.Pointer)(ptr) = nil
		return
	}
	d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(1))

	key := schemaTypeName(resSchema)
	keyPtr := reflect2.PtrOf(key)

	elemPtr := d.elemType.UnsafeNew()
	d.typeDecs[idx].Decode(elemPtr, r)

	d.mapType.UnsafeSetIndex(ptr, keyPtr, elemPtr)
}

func encoderOfMapUnion(e *encoderContext, union *UnionSchema, _ reflect2.Type) ValEncoder {
	encoder := &mapUnionEncoder{
		schema: union,
		values: valueEncoders{context: e},
	}
	if len(union.types) > fewNames {
		encoder.places = make(map[string]int, len(union.types))
		for i, schema := range slices.Backward(union.types) {
			encoder.places[schemaTypeName(schema)] = i
		}
	}
	return encoder
}

type mapUnionEncoder struct {
	schema *UnionSchema
	// places holds the index of each type, the first of its name, if there are
	// too many to look through them for each value.
	places map[string]int
	values valueEncoders
}

func (e *mapUnionEncoder) branch(name string) (Schema, int) {
	if e.places == nil {
		return e.schema.types.Get(name)
	}
	if i, ok := e.places[name]; ok {
		return e.schema.types[i], i
	}
	return nil, -1
}

func (e *mapUnionEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	m := *(*map[string]any)(ptr)

	if len(m) > 1 {
		w.Error = errors.New("avro: cannot encode union map with multiple entries")
		return
	}

	name := "null"
	val := any(nil)
	for k, v := range m {
		name = k
		val = v
		break
	}

	schema, pos := e.branch(name)
	if schema == nil {
		w.Error = fmt.Errorf("avro: unknown union type %s", name)
		return
	}

	w.WriteInt(int32(pos))

	if schema.Type() == Null && val == nil {
		return
	}

	// encode a nil slice as an empty array
	if schema.Type() == Array && val == nil {
		// element data type doesn't matter since it skips iterating the slice
		val = []struct{}{}
	}

	val, err := w.cfg.typeConverters.EncodeTypeConvert(val, e.schema)
	if err != nil && !errors.Is(err, errNoTypeConverter) {
		w.Error = err
		return
	}
	if val == nil {
		if schema.Type() == Null {
			return
		}
		w.Error = fmt.Errorf("avro: cannot encode nil value for non-null union branch %q", name)
		return
	}

	e.values.encode(schema, pos, val, w)
}

func decoderOfNullableUnion(d *decoderContext, schema Schema, typ reflect2.Type) ValDecoder {
	union := schema.(*UnionSchema)
	_, typeIdx := union.Indices()

	// A pointer is decoded through; a slice or a struct held by value is
	// decoded in place.
	baseTyp, isPtr := typ, false
	if v, ok := typ.(*reflect2.UnsafePtrType); ok {
		baseTyp, isPtr = v.Elem(), true
	}
	decoder := decoderOfType(d, union.Types()[typeIdx], baseTyp)

	return &unionNullableDecoder{
		schema:  union,
		typ:     baseTyp,
		isPtr:   isPtr,
		zero:    baseTyp.UnsafeNew(),
		decoder: decoder,
	}
}

type unionNullableDecoder struct {
	schema *UnionSchema
	typ    reflect2.Type
	isPtr  bool
	// zero is a zero value of typ, never written: what a null leaves in a
	// target held by value.
	zero    unsafe.Pointer
	decoder ValDecoder
}

func (d *unionNullableDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	_, schema := getUnionSchema(d.schema, r)
	if schema == nil {
		return
	}

	if schema.Type() == Null {
		d.setNull(ptr)
		return
	}

	if r.cfg.typeConverters.HasAny() {
		defer d.convert(ptr, r)
	}

	// Handle the non-ptr case separately.
	if !d.isPtr {
		if d.typ.UnsafeIsNil(ptr) {
			// Create a new instance.
			newPtr := d.typ.UnsafeNew()
			d.decoder.Decode(newPtr, r)
			d.typ.UnsafeSet(ptr, newPtr)
			return
		}

		// Reuse the existing instance.
		d.decoder.Decode(ptr, r)
		return
	}

	if *(*unsafe.Pointer)(ptr) == nil {
		// Create new instance.
		newPtr := d.typ.UnsafeNew()
		d.decoder.Decode(newPtr, r)
		*(*unsafe.Pointer)(ptr) = newPtr
		return
	}

	// Reuse existing instance.
	d.decoder.Decode(*(*unsafe.Pointer)(ptr), r)
}

// setNull stores what a null decodes to at ptr: a nil pointer, or the zero
// value of a slice or struct. Clearing only the first word would leave a
// slice's length and capacity over a nil array.
func (d *unionNullableDecoder) setNull(ptr unsafe.Pointer) {
	if d.isPtr {
		*(*unsafe.Pointer)(ptr) = nil
		return
	}
	d.typ.UnsafeSet(ptr, d.zero)
}

// convert runs the union's type converter, if one is registered, over the
// value just decoded at ptr, and stores what it returns there. A converter may
// return the target type, or for a pointer the pointed-to type or a pointer to
// it. Anything else is an error: it cannot be stored as the target.
func (d *unionNullableDecoder) convert(ptr unsafe.Pointer, r *Reader) {
	var obj any
	if d.isPtr {
		obj = d.typ.UnsafeIndirect(*(*unsafe.Pointer)(ptr))
	} else {
		obj = d.typ.UnsafeIndirect(ptr)
	}
	obj, err := r.cfg.typeConverters.DecodeTypeConvert(obj, d.schema)
	if errors.Is(err, errNoTypeConverter) {
		return
	}
	if err != nil {
		// Reported, and whatever the converter returned is still stored, as
		// it always was.
		r.Error = err
	}
	if obj == nil {
		d.setNull(ptr)
		return
	}

	v := reflect.ValueOf(obj)
	want := d.typ.Type1()
	switch {
	case v.Type().AssignableTo(want):
		p := reflect.New(want)
		p.Elem().Set(v)
		if d.isPtr {
			*(*unsafe.Pointer)(ptr) = p.UnsafePointer()
			return
		}
		d.typ.UnsafeSet(ptr, p.UnsafePointer())
	case d.isPtr && v.Type().AssignableTo(reflect.PointerTo(want)):
		*(*unsafe.Pointer)(ptr) = v.UnsafePointer()
	default:
		r.ReportError("decode union type converter", fmt.Sprintf("got %s, cannot store it as %s", v.Type(), want))
	}
}

func encoderOfUnionConverterCodec(_ *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)
	var nullIdx int32
	var nullable bool

	if i := slices.IndexFunc(union.Types(), func(s Schema) bool { return s.Type() == Null }); i >= 0 {
		nullIdx = int32(i)
		nullable = true
	}

	return &unionConverterToAnyCodec{
		schema:   union,
		typ:      typ,
		nullable: nullable,
		nullIdx:  nullIdx,
	}
}

type unionConverterToAnyCodec struct {
	schema   *UnionSchema
	typ      reflect2.Type
	nullable bool
	nullIdx  int32
}

func (e *unionConverterToAnyCodec) Encode(ptr unsafe.Pointer, w *Writer) {
	if *(*unsafe.Pointer)(ptr) == nil {
		e.encodeNull(w)
		return
	}

	target := e.typ.UnsafeIndirect(ptr)
	marshaller := target.(UnionConverter)
	val, err := marshaller.ToAny()
	if err != nil {
		w.Error = fmt.Errorf("avro: unable to convert union: %w", err)
		return
	}
	if val == nil {
		e.encodeNull(w)
		return
	}

	typeOf := reflect2.TypeOf(val)
	typeOfUnsafePtr, ok := typeOf.(*reflect2.UnsafePtrType)
	if !ok {
		w.Error = fmt.Errorf("avro: expected ptr but received %q", typeOf.String())
		return
	}
	if reflect2.PtrOf(val) == nil {
		// A nil pointer of a concrete type holds no value either.
		e.encodeNull(w)
		return
	}

	elemType := typeOfUnsafePtr.Elem()
	w.WriteVal(e.schema, elemType.Indirect(val))
}

// encodeNull writes the union's null branch, or reports that it has none.
func (e *unionConverterToAnyCodec) encodeNull(w *Writer) {
	if !e.nullable {
		w.Error = errors.New("avro: unionConverterToAnyCodec: encoding nil value for non nillable union")
		return
	}
	w.WriteInt(e.nullIdx)
}

func encoderOfNullableUnion(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)
	nullIdx, typeIdx := union.Indices()

	var (
		baseTyp reflect2.Type
		isPtr   bool
	)
	switch v := typ.(type) {
	case *reflect2.UnsafePtrType:
		baseTyp = v.Elem()
		isPtr = true
	case *reflect2.UnsafeSliceType:
		baseTyp = v
	}
	encoder := encoderOfType(e, union.Types()[typeIdx], baseTyp)

	return &unionNullableEncoder{
		schema:  union,
		encoder: encoder,
		isPtr:   isPtr,
		nullIdx: int32(nullIdx),
		typeIdx: int32(typeIdx),
	}
}

type unionNullableEncoder struct {
	schema  *UnionSchema
	encoder ValEncoder
	isPtr   bool
	nullIdx int32
	typeIdx int32
}

func (e *unionNullableEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	if *(*unsafe.Pointer)(ptr) == nil {
		w.WriteInt(e.nullIdx)
		return
	}

	w.WriteInt(e.typeIdx)
	newPtr := ptr
	if e.isPtr {
		newPtr = *(*unsafe.Pointer)(ptr)
	}
	e.encoder.Encode(newPtr, w)
}

func decoderOfResolvedUnion(d *decoderContext, schema Schema, _ reflect2.Type) (ValDecoder, error) {
	union := schema.(*UnionSchema)

	types := make([]reflect2.Type, len(union.Types()))
	decoders := make([]ValDecoder, len(union.Types()))
	for i, schema := range union.Types() {
		name := unionResolutionName(schema)

		typ, err := d.cfg.resolver.Type(name)
		if err != nil {
			if d.cfg.config.UnionResolutionError {
				return nil, err
			}

			if d.cfg.config.PartialUnionTypeResolution {
				decoders[i] = nil
				types[i] = nil
				continue
			}

			decoders = []ValDecoder{}
			types = []reflect2.Type{}
			break
		}

		decoder := decoderOfType(d, schema, typ)
		decoders[i] = decoder
		types[i] = typ
	}

	unresolved := make([]unresolvedBranch, len(union.Types()))
	for i, schema := range union.Types() {
		if schema.Type() == Null || i < len(decoders) && decoders[i] != nil {
			continue
		}
		unresolved[i] = unresolvedBranch{name: schemaTypeName(schema), decoder: d.onFirstUse(schema)}
	}

	return &unionResolvedDecoder{
		cfg:        d.cfg,
		schema:     union,
		types:      types,
		decoders:   decoders,
		unresolved: unresolved,
	}, nil
}

type unionResolvedDecoder struct {
	cfg      *frozenConfig
	schema   *UnionSchema
	types    []reflect2.Type
	decoders []ValDecoder
	// unresolved holds the branches that have no decoder in decoders.
	unresolved []unresolvedBranch
}

// unresolvedBranch decodes a branch with no registered Go type, as a map with
// the value under the name of its type. A union can have many branches of which
// the data uses few, so it builds its decoder when it first needs that. So too
// the Go type: Go never frees the array types that fixed types are read into.
type unresolvedBranch struct {
	name    string
	decoder func() genericDecoder
}

func (d *unionResolvedDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	i, schema := getUnionSchema(d.schema, r)
	if schema == nil {
		return
	}

	pObj := (*any)(ptr)

	if schema.Type() == Null {
		*pObj = nil
		return
	}

	defer func() {
		obj, err := r.cfg.typeConverters.DecodeTypeConvert(*pObj, d.schema)
		if err != nil && !errors.Is(err, errNoTypeConverter) {
			r.Error = err
		}
		*pObj = obj
	}()

	if i >= len(d.decoders) || d.decoders[i] == nil {
		if d.cfg.config.UnionResolutionError {
			r.ReportError("decode union type", "unknown union type")
			return
		}

		// We cannot resolve this, set it to the map type
		branch := d.unresolved[i].decoder()
		if branch.err != nil {
			r.ReportError("Union", branch.err.Error())
			return
		}
		*pObj = map[string]any{d.unresolved[i].name: genericDecode(branch.typ, branch.dec, r)}
		return
	}

	typ := d.types[i]
	var newPtr unsafe.Pointer
	switch typ.Kind() {
	case reflect.Map:
		mapType := typ.(*reflect2.UnsafeMapType)
		newPtr = mapType.UnsafeMakeMap(0)

	case reflect.Slice:
		mapType := typ.(*reflect2.UnsafeSliceType)
		newPtr = mapType.UnsafeMakeSlice(0, 0)

	case reflect.Pointer:
		// The decoder of a pointer type stores the pointer it decodes into the
		// slot it is given, so it gets a pointer slot, not the pointed-to
		// type's storage: that is where the garbage collector does not look for
		// a pointer, and for a zero-size type it is the word every zero-size
		// allocation shares.
		newPtr = unsafe.Pointer(new(unsafe.Pointer))

	default:
		newPtr = typ.UnsafeNew()
	}

	d.decoders[i].Decode(newPtr, r)

	*pObj = typ.UnsafeIndirect(newPtr)
}

// decoderOfUnionConverterCodec decodes a union into a UnionConverter: typ is
// a pointer to a converter, or a converter struct held by value (its methods
// on the pointer), which is decoded in place.
func decoderOfUnionConverterCodec(d *decoderContext, schema *UnionSchema, typ reflect2.Type) ValDecoder {
	anyDecoder := createDecoderOfUnion(d, schema, reflect2.Type2(reflect.TypeFor[any]()))
	nullable := slices.ContainsFunc(schema.Types(), func(schema Schema) bool {
		return schema.Type() == Null
	})

	return &unionConverterFromAnyCodec{
		decoder:  anyDecoder,
		schema:   schema,
		nullable: nullable,
		typ:      typ,
		zero:     typ.UnsafeNew(),
	}
}

type unionConverterFromAnyCodec struct {
	decoder  ValDecoder
	schema   *UnionSchema
	nullable bool
	typ      reflect2.Type
	// zero is a zero value of typ, never written: a nil pointer, or a zero
	// struct.
	zero unsafe.Pointer
}

func (d *unionConverterFromAnyCodec) Decode(ptr unsafe.Pointer, r *Reader) {
	obj := new(any)
	newPtr := reflect2.PtrOf(obj)
	d.decoder.Decode(newPtr, r)

	if *obj == nil {
		if !d.nullable {
			r.Error = errors.New("avro: cannot decode nil value in non-nullable union type")
			return
		}
		// A null leaves no converter, or a zero one held by value, not the
		// previous message's.
		d.typ.UnsafeSet(ptr, d.zero)
		return
	}

	var target any
	if d.typ.Kind() == reflect.Pointer {
		ptrType := d.typ.(*reflect2.UnsafePtrType).Elem()
		elemPtr := ptrType.UnsafeNew()
		*(*unsafe.Pointer)(ptr) = elemPtr
		target = d.typ.UnsafeIndirect(ptr)
	} else {
		// Held by value: start from the zero value, as a fresh converter
		// does, and call the methods on its address.
		d.typ.UnsafeSet(ptr, d.zero)
		target = reflect2.PtrTo(d.typ).UnsafeIndirect(unsafe.Pointer(&ptr))
	}

	unionConverter := target.(UnionConverter)
	if err := unionConverter.FromAny(*obj); err != nil {
		r.ReportError("Union", err.Error())
		return
	}
}

func unionResolutionName(schema Schema) string {
	name := schemaTypeName(schema)
	switch schema.Type() {
	case Map:
		name += ":"
		valSchema := schema.(*MapSchema).Values()
		valName := schemaTypeName(valSchema)

		name += valName

	case Array:
		name += ":"
		itemSchema := schema.(*ArraySchema).Items()
		itemName := schemaTypeName(itemSchema)

		name += itemName
	}

	return name
}

func encoderOfResolverUnion(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)

	names, err := e.cfg.resolver.Name(typ)
	if err != nil {
		if pointsToIntegerOrTime(typ) {
			return encoderOfPtrUnion(e, union, typ)
		}
		if names = integerUnionNames(typ.Kind()); names == nil {
			return &errorEncoder{err: err}
		}
	}

	var pos int
	for _, name := range names {
		if idx := strings.Index(name, ":"); idx > 0 {
			name = name[:idx]
		}

		schema, pos = union.Types().Get(name)
		if schema != nil {
			break
		}
	}
	if schema == nil {
		return &errorEncoder{err: fmt.Errorf("avro: unknown union type %s", names[0])}
	}

	encoder := encoderOfType(e, schema, typ)
	if _, ok := encoder.(timestampEncoder); ok {
		return encoderOfTimeUnion(e, union, typ, names)
	}

	if schema.Type() == Int && typ.Kind() == reflect.Int && slices.Contains(names, string(Long)) {
		if long, longPos := union.Types().Get(string(Long)); long != nil {
			return &unionIntOrLongEncoder{
				intPos:      pos,
				longPos:     longPos,
				intEncoder:  encoder,
				longEncoder: encoderOfType(e, long, typ),
			}
		}
	}

	return &unionResolverEncoder{
		pos:     pos,
		encoder: encoder,
	}
}

// integerUnionNames returns the union branches for an integer type the
// resolver does not know, a named or an unsigned one: those of the basic type
// of its kind, as the int and long codecs take it. Go's uint and uint64 have
// none.
func integerUnionNames(kind reflect.Kind) []string {
	switch kind {
	case reflect.Int:
		return []string{string(Int), string(Long)}
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16:
		return []string{string(Int)}
	case reflect.Int64, reflect.Uint32:
		return []string{string(Long)}
	default:
		return nil
	}
}

// pointsToIntegerOrTime reports whether typ is a pointer, or a pointer to
// pointers, to an integer type or to time.Time.
func pointsToIntegerOrTime(typ reflect2.Type) bool {
	if typ.Kind() != reflect.Pointer || pointsToItself(typ) {
		return false
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.(*reflect2.UnsafePtrType).Elem()
	}
	switch typ.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	default:
		return typ.Type1() == timeType
	}
}

// encoderOfPtrUnion is for a pointer to an integer or to a time.Time, such as
// a *int, which the resolver does not know: nil goes in the union's null
// branch, and the value it points to goes where that value's own type goes.
func encoderOfPtrUnion(e *encoderContext, union *UnionSchema, typ reflect2.Type) ValEncoder {
	encoder := createEncoderOfUnion(e, union, typ.(*reflect2.UnsafePtrType).Elem())
	if _, failed := encoder.(*errorEncoder); failed {
		return encoder
	}
	_, nullIdx := union.Types().Get(string(Null))
	return &unionPtrEncoder{nullIdx: nullIdx, encoder: encoder}
}

type unionPtrEncoder struct {
	// nullIdx is the null branch's index, or -1.
	nullIdx int
	encoder ValEncoder
}

func (e *unionPtrEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	p := *(*unsafe.Pointer)(ptr)
	if p != nil {
		e.encoder.Encode(p, w)
		return
	}
	if e.nullIdx < 0 {
		w.Error = errors.New("avro: cannot encode nil pointer under a union without null")
		return
	}
	w.WriteInt(int32(e.nullIdx))
}

// unionIntOrLongEncoder writes a Go int under a union with both "int" and
// "long". A value that fits an Avro int goes in the int branch, as every value
// did before, and one that does not goes in the long branch.
type unionIntOrLongEncoder struct {
	intPos      int
	longPos     int
	intEncoder  ValEncoder
	longEncoder ValEncoder
}

func (e *unionIntOrLongEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	if fitsInt(*(*int)(ptr)) {
		w.WriteInt(int32(e.intPos))
		e.intEncoder.Encode(ptr, w)
		return
	}
	w.WriteInt(int32(e.longPos))
	e.longEncoder.Encode(ptr, w)
}

// timestampEncoder is an encoder of a time.Time for a type that cannot hold
// every one.
type timestampEncoder interface {
	ValEncoder
	// holds reports whether t is in the range of the type.
	holds(t time.Time) bool
}

// encoderOfTimeUnion is for a time.Time under a union in which the first type
// of names is a timestamp. The value goes to the first that can hold it.
func encoderOfTimeUnion(e *encoderContext, union *UnionSchema, typ reflect2.Type, names []string) ValEncoder {
	encoder := &unionTimeEncoder{}
	for _, name := range names {
		schema, pos := union.Types().Get(name)
		if schema == nil {
			continue
		}
		branch := unionResolverEncoder{pos: pos, encoder: encoderOfType(e, schema, typ)}
		encoder.branches = append(encoder.branches, branch)
		if _, ok := branch.encoder.(timestampEncoder); !ok {
			break
		}
	}
	if len(encoder.branches) == 1 {
		return &encoder.branches[0]
	}
	return encoder
}

// unionTimeEncoder writes a time.Time in the first of its branches that can
// hold it. The last one, before which all are timestamps, takes a value that
// none of the others can hold, and reports one that it cannot hold either.
type unionTimeEncoder struct {
	branches []unionResolverEncoder
}

func (e *unionTimeEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	t := *(*time.Time)(ptr)
	last := len(e.branches) - 1
	for i := range last {
		if e.branches[i].encoder.(timestampEncoder).holds(t) {
			e.branches[i].Encode(ptr, w)
			return
		}
	}
	e.branches[last].Encode(ptr, w)
}

type unionResolverEncoder struct {
	pos     int
	encoder ValEncoder
}

func (e *unionResolverEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	w.WriteInt(int32(e.pos))

	e.encoder.Encode(ptr, w)
}

func getUnionSchema(schema *UnionSchema, r *Reader) (int, Schema) {
	types := schema.Types()

	idx := int(r.ReadInt())
	if r.Error != nil {
		// After an error ReadInt returns 0. Branch 0 can be the record being
		// decoded, and decoding it would walk the schema to MaxDepth.
		return 0, nil
	}
	if idx < 0 || idx > len(types)-1 {
		r.ReportError("decode union type", "unknown union type")
		return 0, nil
	}

	return idx, types[idx]
}
