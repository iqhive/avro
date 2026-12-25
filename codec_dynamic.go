package avro

import (
	"errors"
	"reflect"
	"sync"
	"unsafe"

	"github.com/modern-go/reflect2"
)

type efaceDecoder struct {
	schema Schema
	typ    reflect2.Type
	dec    ValDecoder
}

func newEfaceDecoder(d *decoderContext, schema Schema) *efaceDecoder {
	typ, _ := genericReceiver(schema)
	dec := decoderOfType(d, schema, typ)

	return &efaceDecoder{
		schema: schema,
		typ:    typ,
		dec:    dec,
	}
}

func (d *efaceDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	pObj := (*any)(ptr)

	defer func() {
		obj, err := r.cfg.typeConverters.DecodeTypeConvert(*pObj, d.schema)
		if err != nil && !errors.Is(err, errNoTypeConverter) {
			r.Error = err
		}
		*pObj = obj
	}()

	if *pObj == nil {
		*pObj = genericDecode(d.typ, d.dec, r)
		return
	}

	typ := reflect2.TypeOf(*pObj)
	if typ.Kind() != reflect.Pointer {
		*pObj = genericDecode(d.typ, d.dec, r)
		return
	}

	// The pointer may lead back to this any, with no record in between to
	// count against Config.MaxDepth, so that level counts.
	if !r.enter() {
		return
	}
	defer r.leave()
	ptrType := typ.(*reflect2.UnsafePtrType)
	ptrElemType := ptrType.Elem()
	if reflect2.IsNil(*pObj) {
		obj := ptrElemType.New()
		r.ReadVal(d.schema, obj)
		*pObj = obj
		return
	}
	r.ReadVal(d.schema, *pObj)
}

type interfaceEncoder struct {
	schema Schema
	typ    reflect2.Type
	values valueEncoders
}

func (e *interfaceEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	obj := e.typ.UnsafeIndirect(ptr)

	obj, err := w.cfg.typeConverters.EncodeTypeConvert(obj, e.schema)
	if err != nil && !errors.Is(err, errNoTypeConverter) {
		w.Error = err
		return
	}

	if holdsPointer(obj) {
		// The pointer may lead back to this any, with no record in between
		// to count against Config.MaxDepth, so that level counts.
		if !w.enter() {
			return
		}
		e.values.encode(e.schema, 0, obj, w)
		w.leave()
		return
	}
	e.values.encode(e.schema, 0, obj, w)
}

// valueEncoders holds the encoders of the values that Go interfaces hold at one
// place in a schema. The type of a value is known only when there is one, so
// its encoder is built then, with those that the context has built before. The
// Config's cache is not used: it finds an encoder by a walk of all that the
// schema holds, which for records nested in each other takes time in
// proportion to the square of their number.
type valueEncoders struct {
	context  *encoderContext
	encoders sync.Map // map[valueKey]ValEncoder
}

// valueKey is the Go type of a value, and which type of a union it is for.
type valueKey struct {
	branch int
	rtype  uintptr
}

func (v *valueEncoders) encode(schema Schema, branch int, val any, w *Writer) {
	key := valueKey{branch: branch, rtype: reflect2.RTypeOf(val)}
	encoder, ok := v.encoders.Load(key)
	if !ok {
		encoder = v.build(schema, reflect2.TypeOf(val))
		v.encoders.Store(key, encoder)
	}
	encoder.(ValEncoder).Encode(reflect2.PtrOf(val), w)
}

func (v *valueEncoders) build(schema Schema, typ reflect2.Type) ValEncoder {
	v.context.later.Lock()
	defer v.context.later.Unlock()

	if typ == nil {
		typ = reflect2.TypeOf((*null)(nil))
	}
	encoder := encoderOfType(v.context, schema, typ)
	if typ.LikePtr() {
		encoder = &onePtrEncoder{encoder}
	}
	return encoder
}

func holdsPointer(obj any) bool {
	return reflect.ValueOf(obj).Kind() == reflect.Pointer
}
