package avro

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/go-viper/mapstructure/v2"
)

// DefaultSchemaCache is the default cache for schemas.
var DefaultSchemaCache = &SchemaCache{}

// SkipNameValidation sets whether to skip name validation.
// Avro spec incurs a strict naming convention for names and aliases, however official Avro tools do not follow that
// More info:
// https://lists.apache.org/thread/39v98os6wdpyr6w31xdkz0yzol51fsrr
// https://github.com/apache/avro/pull/1995
var SkipNameValidation = false

// Parse parses a schema string.
func Parse(schema string) (Schema, error) {
	return ParseBytes([]byte(schema))
}

// ParseWithCache parses a schema string using the given namespace and schema cache.
func ParseWithCache(schema, namespace string, cache *SchemaCache) (Schema, error) {
	return ParseBytesWithCache([]byte(schema), namespace, cache)
}

// MustParse parses a schema string, panicking if there is an error.
func MustParse(schema string) Schema {
	parsed, err := Parse(schema)
	if err != nil {
		panic(err)
	}

	return parsed
}

// ParseFiles parses the schemas in the files, in the order they appear, returning the last schema.
//
// This is useful when your schemas rely on other schemas.
func ParseFiles(paths ...string) (Schema, error) {
	var schema Schema
	for _, path := range paths {
		s, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return nil, err
		}

		schema, err = ParseBytes(s)
		if err != nil {
			return nil, err
		}
	}

	return schema, nil
}

// ParseBytes parses a schema byte slice.
func ParseBytes(schema []byte) (Schema, error) {
	return ParseBytesWithCache(schema, "", DefaultSchemaCache)
}

// ParseBytesWithCache parses a schema byte slice using the given namespace and schema cache.
func ParseBytesWithCache(schema []byte, namespace string, cache *SchemaCache) (Schema, error) {
	var parsed any
	if err := unmarshalSchemaJSON(schema, &parsed); err != nil {
		parsed = string(schema)
	}

	internalCache := &SchemaCache{}
	internalCache.AddAll(cache)

	seen := newSeenCache(len(schema))
	s, err := parseType(namespace, parsed, seen, internalCache)
	if err != nil {
		return nil, err
	}

	// derefSchema writes into the new schemas, so it runs before they are in
	// cache, where other goroutines can find them.
	if s, err = derefSchema(s, seen.earlier); err != nil {
		return nil, err
	}
	cache.AddAll(internalCache)

	return s, nil
}

// unmarshalSchemaJSON decodes the JSON of a schema or protocol into v with
// its numbers kept as json.Number, so defaults are checked and converted
// exactly rather than through float64. Like json.Unmarshal, it refuses
// anything after the value.
func unmarshalSchemaJSON(data []byte, v any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	var trailing any
	switch err := decoder.Decode(&trailing); {
	case errors.Is(err, io.EOF):
		return nil
	case err == nil:
		return errors.New("avro: multiple JSON values in schema")
	default:
		return err
	}
}

func parseType(namespace string, v any, seen seenCache, cache *SchemaCache) (Schema, error) {
	switch val := v.(type) {
	case nil:
		return &NullSchema{}, nil

	case string:
		return parsePrimitiveType(namespace, val, seen, cache)

	case map[string]any:
		return parseComplexType(namespace, val, seen, cache)

	case []any:
		return parseUnion(namespace, val, seen, cache)
	}

	return nil, fmt.Errorf("avro: unknown type: %v", v)
}

func parsePrimitiveType(namespace, s string, seen seenCache, cache *SchemaCache) (Schema, error) {
	typ := Type(s)
	switch typ {
	case Null:
		return &NullSchema{}, nil

	case String, Bytes, Int, Long, Float, Double, Boolean:
		return parsePrimitive(typ, nil)

	default:
		name := fullName(namespace, s)
		if err := seen.expansion.take(int64(len(name))); err != nil {
			return nil, err
		}
		schema := cache.Get(name)
		if schema != nil {
			seen.fromCache(name, schema)
			return schema, nil
		}

		return nil, fmt.Errorf("avro: unknown type: %s", s)
	}
}

func parseComplexType(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	if val, ok := m["type"].([]any); ok {
		// Note: According to the spec, this is not allowed:
		// 		https://avro.apache.org/docs/1.12.0/specification/#schema-declaration
		// The "type" property in an object must be a string. A union type will be a slice,
		// but NOT an object with a "type" property that is a slice.
		// Might be advisable to remove this call (tradeoff between better conformance
		// with the spec vs. possible backwards-compatibility issue).
		return parseUnion(namespace, val, seen, cache)
	}

	str, ok := m["type"].(string)
	if !ok {
		return nil, fmt.Errorf("avro: unknown type: %+v", m)
	}
	typ := Type(str)

	switch typ {
	case String, Bytes, Int, Long, Float, Double, Boolean, Null:
		return parsePrimitive(typ, m)

	case Record, Error:
		return parseRecord(typ, namespace, m, seen, cache)

	case Enum:
		return parseEnum(namespace, m, seen, cache)

	case Array:
		return parseArray(namespace, m, seen, cache)

	case Map:
		return parseMap(namespace, m, seen, cache)

	case Fixed:
		return parseFixed(namespace, m, seen, cache)

	default:
		return parseType(namespace, string(typ), seen, cache)
	}
}

type primitiveSchema struct {
	Type  string         `mapstructure:"type"`
	Props map[string]any `mapstructure:",remain"`
}

func parsePrimitive(typ Type, m map[string]any) (Schema, error) {
	if len(m) == 0 {
		if typ == Null {
			return &NullSchema{}, nil
		}
		return NewPrimitiveSchema(typ, nil), nil
	}

	var (
		p    primitiveSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &p, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding primitive: %w", err)
	}

	var logical LogicalSchema
	if logicalType := logicalTypeProperty(p.Props); logicalType != "" {
		logical = parsePrimitiveLogicalType(typ, logicalType, p.Props)
		if logical != nil {
			delete(p.Props, "logicalType")
		}
	}

	if typ == Null {
		return NewNullSchema(WithProps(p.Props)), nil
	}
	return NewPrimitiveSchema(typ, logical, WithProps(p.Props)), nil
}

func parsePrimitiveLogicalType(typ Type, lt string, props map[string]any) LogicalSchema {
	ltyp := LogicalType(lt)
	if (typ == String && ltyp == UUID) ||
		(typ == Int && (ltyp == Date || ltyp == TimeMillis)) ||
		(typ == Long && (ltyp == TimeMicros || isTimestampLogicalType(ltyp))) {
		return NewPrimitiveLogicalSchema(ltyp)
	}

	if typ == Bytes && ltyp == Decimal {
		return parseDecimalLogicalType(-1, props)
	}

	return nil // otherwise, not a recognized logical type
}

type recordSchema struct {
	Type      string           `mapstructure:"type"`
	Name      string           `mapstructure:"name"`
	Namespace string           `mapstructure:"namespace"`
	Aliases   []string         `mapstructure:"aliases"`
	Doc       string           `mapstructure:"doc"`
	Fields    []map[string]any `mapstructure:"fields"`
	Props     map[string]any   `mapstructure:",remain"`
}

func parseRecord(typ Type, namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	var (
		r    recordSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &r, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding record: %w", err)
	}

	if err := checkParsedName(r.Name); err != nil {
		return nil, err
	}
	if r.Namespace == "" {
		r.Namespace = namespace
	}

	if !slices.Contains(meta.Keys, "fields") {
		return nil, errors.New("avro: record must have an array of fields")
	}
	if err := seen.takeNames(r.Namespace, r.Name, r.Aliases); err != nil {
		return nil, err
	}
	fields := make([]*Field, len(r.Fields))

	var (
		rec *RecordSchema
		err error
	)
	switch typ {
	case Record:
		rec, err = NewRecordSchema(r.Name, r.Namespace, fields,
			WithAliases(r.Aliases), WithDoc(r.Doc), WithProps(r.Props),
		)
	case Error:
		rec, err = NewErrorRecordSchema(r.Name, r.Namespace, fields,
			WithAliases(r.Aliases), WithDoc(r.Doc), WithProps(r.Props),
		)
	}
	if err != nil {
		return nil, err
	}

	if err = seen.Add(rec.FullName()); err != nil {
		return nil, err
	}

	ref := NewRefSchema(rec)
	cache.Add(rec.FullName(), ref)
	if err := addAliases(rec, ref, seen, cache); err != nil {
		return nil, err
	}

	fieldNames := make(map[string]struct{})
	for i, f := range r.Fields {
		field, err := parseField(rec.namespace, f, seen, cache)
		if err != nil {
			return nil, err
		}

		if _, exists := fieldNames[field.name]; exists {
			return nil, fmt.Errorf("avro: duplicate field name %q", field.name)
		}
		fieldNames[field.name] = struct{}{}

		fields[i] = field
	}

	return rec, nil
}

type fieldSchema struct {
	Name    string         `mapstructure:"name"`
	Aliases []string       `mapstructure:"aliases"`
	Type    any            `mapstructure:"type"`
	Doc     string         `mapstructure:"doc"`
	Default any            `mapstructure:"default"`
	Order   Order          `mapstructure:"order"`
	Props   map[string]any `mapstructure:",remain"`
}

func parseField(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (*Field, error) {
	var (
		f    fieldSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &f, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding field: %w", err)
	}

	if err := checkParsedName(f.Name); err != nil {
		return nil, err
	}

	if !slices.Contains(meta.Keys, "type") {
		return nil, errors.New("avro: field requires a type")
	}
	typ, err := parseType(namespace, f.Type, seen, cache)
	if err != nil {
		return nil, err
	}

	if !slices.Contains(meta.Keys, "default") {
		f.Default = NoDefault
	}

	field, err := NewField(f.Name, typ,
		WithDefault(f.Default), WithAliases(f.Aliases), WithDoc(f.Doc), WithOrder(f.Order), WithProps(f.Props),
		withSeen(seen),
	)
	if err != nil {
		return nil, err
	}

	return field, nil
}

type enumSchema struct {
	Name      string         `mapstructure:"name"`
	Namespace string         `mapstructure:"namespace"`
	Aliases   []string       `mapstructure:"aliases"`
	Type      string         `mapstructure:"type"`
	Doc       string         `mapstructure:"doc"`
	Symbols   []string       `mapstructure:"symbols"`
	Default   string         `mapstructure:"default"`
	Props     map[string]any `mapstructure:",remain"`
}

func parseEnum(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	var (
		e    enumSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &e, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding enum: %w", err)
	}

	if err := checkParsedName(e.Name); err != nil {
		return nil, err
	}
	if e.Namespace == "" {
		e.Namespace = namespace
	}

	if err := seen.takeNames(e.Namespace, e.Name, e.Aliases); err != nil {
		return nil, err
	}
	enum, err := NewEnumSchema(e.Name, e.Namespace, e.Symbols,
		WithDefault(e.Default), WithAliases(e.Aliases), WithDoc(e.Doc), WithProps(e.Props),
	)
	if err != nil {
		return nil, err
	}

	if err = seen.Add(enum.FullName()); err != nil {
		return nil, err
	}

	ref := NewRefSchema(enum)
	cache.Add(enum.FullName(), ref)
	if err := addAliases(enum, enum, seen, cache); err != nil {
		return nil, err
	}

	return enum, nil
}

type arraySchema struct {
	Type  string         `mapstructure:"type"`
	Items any            `mapstructure:"items"`
	Props map[string]any `mapstructure:",remain"`
}

func parseArray(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	var (
		a    arraySchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &a, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding array: %w", err)
	}

	if !slices.Contains(meta.Keys, "items") {
		return nil, errors.New("avro: array must have an items key")
	}
	schema, err := parseType(namespace, a.Items, seen, cache)
	if err != nil {
		return nil, err
	}

	return NewArraySchema(schema, WithProps(a.Props)), nil
}

type mapSchema struct {
	Type   string         `mapstructure:"type"`
	Values any            `mapstructure:"values"`
	Props  map[string]any `mapstructure:",remain"`
}

func parseMap(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	var (
		ms   mapSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &ms, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding map: %w", err)
	}

	if !slices.Contains(meta.Keys, "values") {
		return nil, errors.New("avro: map must have an values key")
	}
	schema, err := parseType(namespace, ms.Values, seen, cache)
	if err != nil {
		return nil, err
	}

	return NewMapSchema(schema, WithProps(ms.Props)), nil
}

func parseUnion(namespace string, v []any, seen seenCache, cache *SchemaCache) (Schema, error) {
	var err error
	types := make([]Schema, len(v))
	for i := range v {
		types[i], err = parseType(namespace, v[i], seen, cache)
		if err != nil {
			return nil, err
		}
	}

	return NewUnionSchema(types)
}

type fixedSchema struct {
	Name      string         `mapstructure:"name"`
	Namespace string         `mapstructure:"namespace"`
	Aliases   []string       `mapstructure:"aliases"`
	Type      string         `mapstructure:"type"`
	Size      int            `mapstructure:"size"`
	Props     map[string]any `mapstructure:",remain"`
}

func parseFixedSize(raw any) (int, error) {
	var size float64
	switch value := raw.(type) {
	case json.Number:
		var err error
		size, err = value.Float64()
		if err != nil && !math.IsInf(size, 0) {
			return 0, errors.New("avro: fixed size must be an integer")
		}
	case float64:
		// Retain support for internal callers that built the map directly.
		size = value
	default:
		return 0, errors.New("avro: fixed size must be an integer")
	}
	if math.IsNaN(size) || size != math.Trunc(size) {
		return 0, errors.New("avro: fixed size must be an integer")
	}
	if size < 0 {
		return 0, errors.New("avro: fixed size cannot be negative")
	}
	if size > maxFixedSchemaSize {
		return 0, fmt.Errorf("avro: fixed size %v is greater than the maximum %d", size, maxFixedSchemaSize)
	}
	return int(size), nil
}

func parseFixed(namespace string, m map[string]any, seen seenCache, cache *SchemaCache) (Schema, error) {
	rawSize, exists := m["size"]
	if !exists {
		return nil, errors.New("avro: fixed must have a size")
	}
	size, err := parseFixedSize(rawSize)
	if err != nil {
		return nil, err
	}

	var (
		f    fixedSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(m, &f, &meta); err != nil {
		return nil, fmt.Errorf("avro: error decoding fixed: %w", err)
	}

	if err := checkParsedName(f.Name); err != nil {
		return nil, err
	}
	if f.Namespace == "" {
		f.Namespace = namespace
	}

	if !slices.Contains(meta.Keys, "size") {
		return nil, errors.New("avro: fixed must have a size")
	}
	f.Size = size

	var logical LogicalSchema
	if logicalType := logicalTypeProperty(f.Props); logicalType != "" {
		logical = parseFixedLogicalType(f.Size, logicalType, f.Props)
		if logical != nil {
			delete(f.Props, "logicalType")
		}
	}

	if err := seen.takeNames(f.Namespace, f.Name, f.Aliases); err != nil {
		return nil, err
	}
	fixed, err := NewFixedSchema(f.Name, f.Namespace, f.Size, logical, WithAliases(f.Aliases), WithProps(f.Props))
	if err != nil {
		return nil, err
	}

	if err = seen.Add(fixed.FullName()); err != nil {
		return nil, err
	}

	ref := NewRefSchema(fixed)
	cache.Add(fixed.FullName(), ref)
	if err := addAliases(fixed, fixed, seen, cache); err != nil {
		return nil, err
	}

	return fixed, nil
}

func parseFixedLogicalType(size int, lt string, props map[string]any) LogicalSchema {
	ltyp := LogicalType(lt)
	switch {
	case ltyp == Duration && size == 12:
		return NewPrimitiveLogicalSchema(Duration)
	case ltyp == Decimal:
		return parseDecimalLogicalType(size, props)
	}

	return nil
}

type decimalSchema struct {
	Precision int `mapstructure:"precision"`
	Scale     int `mapstructure:"scale"`
}

func parseDecimalLogicalType(size int, props map[string]any) LogicalSchema {
	var (
		d    decimalSchema
		meta mapstructure.Metadata
	)
	if err := decodeMap(props, &d, &meta); err != nil {
		return nil
	}
	decType := newDecimalLogicalType(size, d.Precision, d.Scale)
	if decType != nil {
		// Remove the properties that we consumed
		delete(props, "precision")
		delete(props, "scale")
	}
	return decType
}

func newDecimalLogicalType(size, prec, scale int) LogicalSchema {
	if prec <= 0 {
		return nil
	}

	if size > 0 {
		// The most digits a signed size-byte value holds: floor(log10(2^(8n-1)
		// - 1)), worked out as the specification and the Java implementation
		// do. 2^(8n) - 1, an unsigned range, allowed a digit too many for some
		// sizes, and math.Pow overflows to infinity from 128 bytes up.
		maxPrecision := int(math.Floor(math.Log10(2) * float64(8*size-1)))
		if prec > maxPrecision {
			return nil
		}
	}

	// Decoding a value computes 10^scale, so no matter where the precision
	// comes from it must stay within reach. An invalid decimal falls back to
	// the underlying type, as the other checks here do.
	if prec > maxDecimalPrecision {
		return nil
	}

	if scale < 0 {
		return nil
	}

	// Scale may not be bigger than precision
	if scale > prec {
		return nil
	}

	return NewDecimalLogicalSchema(prec, scale)
}

func fullName(namespace, name string) string {
	if len(namespace) == 0 || strings.ContainsRune(name, '.') {
		return name
	}

	return namespace + "." + name
}

func checkParsedName(name string) error {
	if name == "" {
		return errors.New("avro: non-empty name key required")
	}
	return nil
}

func decodeMap(in, v any, meta *mapstructure.Metadata) error {
	cfg := &mapstructure.DecoderConfig{
		DecodeHook: mapstructure.DecodeHookFuncType(func(from, to reflect.Type, data any) (any, error) {
			if from != reflect.TypeFor[json.Number]() {
				return data, nil
			}
			switch to.Kind() {
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
				value, err := data.(json.Number).Int64()
				if err != nil {
					return nil, err
				}
				if to.Bits() < 64 {
					min := -(1 << (to.Bits() - 1))
					max := 1<<(to.Bits()-1) - 1
					if value < int64(min) || value > int64(max) {
						return nil, fmt.Errorf("avro: number %d overflows %s", value, to)
					}
				}
				return reflect.ValueOf(value).Convert(to).Interface(), nil
			default:
				return data, nil
			}
		}),
		MatchName:  func(mapKey, fieldName string) bool { return mapKey == fieldName },
		ZeroFields: true,
		Metadata:   meta,
		Result:     v,
	}

	decoder, _ := mapstructure.NewDecoder(cfg)
	return decoder.Decode(in)
}

// derefSchema writes the first use of each named type in schema as the type's
// definition and every later use as a reference, so that schema's String
// defines each type once and parses on its own. It writes only into the
// schemas this parse created. A schema this parse took from the cache
// (earlier holds those) belongs to an earlier parse and may be in use in
// other goroutines, so where one has to change, a copy of it takes the
// change. It refuses a schema that holds two different definitions of one
// name, as Java does.
func derefSchema(schema Schema, earlier map[Schema]struct{}) (Schema, error) {
	d := &dereferencer{seen: map[string]NamedSchema{}, earlier: earlier, alike: map[NamedSchema]struct{}{}}
	s, _ := d.walk(schema, false)
	if d.err != nil {
		return nil, d.err
	}
	return s, nil
}

// seenCache holds what one parse has met: the names and aliases it defined,
// which may not repeat, the schemas it took from the cache that were there
// before it began (see derefSchema), and what more its text may stand for. Its
// copies share them.
type seenCache struct {
	names     map[string]struct{}
	earlier   map[Schema]struct{}
	expansion *expansion
}

// newSeenCache returns what a parse of size bytes of text begins with.
func newSeenCache(size int) seenCache {
	return seenCache{
		names:     map[string]struct{}{},
		earlier:   map[Schema]struct{}{},
		expansion: &expansion{left: maxExpansion + expansionPerByte*int64(size)},
	}
}

// takeNames counts the full names of a type and of its aliases.
func (c seenCache) takeNames(namespace, name string, aliases []string) error {
	prefix := int64(max(len(namespace), strings.LastIndexByte(name, '.')) + 1)
	size := prefix + int64(len(name))
	for _, alias := range aliases {
		size += prefix + int64(len(alias))
	}
	return c.expansion.take(size)
}

func (c seenCache) Add(name string) error {
	if _, ok := c.names[name]; ok {
		return fmt.Errorf("duplicate name %q", name)
	}
	c.names[name] = struct{}{}
	return nil
}

// fromCache records schema, which the cache holds under name, as an earlier
// parse's unless this parse put it there.
func (c seenCache) fromCache(name string, schema Schema) {
	if _, ours := c.names[name]; ours {
		return
	}
	c.addEarlier(schema)
}

func (c seenCache) addEarlier(schema Schema) {
	if hasChildren(schema) {
		c.earlier[schema] = struct{}{}
	}
}

// addAliases registers the aliases of schema, which the cache holds as entry
// under its full name. An alias may not repeat a name or an alias seen in
// this parse, because a reference by that name would then change what it
// refers to. A name that an earlier parse defined keeps its type and the
// alias is left out, as when a reader renames the writer's record and keeps
// the old name as an alias. An alias that an earlier parse registered is
// replaced, as when a schema is parsed again.
func addAliases(schema NamedSchema, entry Schema, seen seenCache, cache *SchemaCache) error {
	aliases := schema.Aliases()
	listed := make(map[string]struct{}, len(aliases))
	for _, alias := range aliases {
		if _, twice := listed[alias]; twice || alias == schema.FullName() {
			continue
		}
		listed[alias] = struct{}{}
		if err := seen.Add(alias); err != nil {
			return fmt.Errorf("avro: alias %q conflicts with an existing schema name", alias)
		}
		if existing := cache.Get(alias); existing != nil && definesName(existing, alias) {
			// The alias, now one of this parse's names, still finds an
			// earlier parse's schema.
			seen.addEarlier(existing)
			continue
		}
		cache.Add(alias, entry)
	}
	return nil
}

// definesName reports whether schema is the type called name, rather than a
// type that has name as an alias.
func definesName(schema Schema, name string) bool {
	if ref, ok := schema.(*RefSchema); ok {
		schema = ref.Schema()
	}
	named, ok := schema.(NamedSchema)
	return ok && named.FullName() == name
}

// A schema can stand for much more than its text: each name takes over the
// namespace around it, and the default of a record those of the fields it
// leaves out. A text of a few kilobytes could so take gigabytes. What a schema
// stands for may take maxExpansion bytes, and expansionPerByte more for each
// byte of its text, which is far more than schemas in use take.
const (
	maxExpansion     = 16 << 20
	expansionPerByte = 8
)

var errExpansion = errors.New("avro: the schema's names and defaults take too much when written in full")

// expansion is how many more bytes a schema may stand for.
type expansion struct {
	left int64
}

func (e *expansion) take(size int64) error {
	if e == nil {
		return nil
	}
	e.left -= size
	if e.left < 0 {
		return errExpansion
	}
	return nil
}

func logicalTypeProperty(props map[string]any) string {
	if lt, ok := props["logicalType"].(string); ok {
		return lt
	}
	return ""
}
