package avro

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/modern-go/reflect2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A reference to a type that the schema does not define writes only its name
// in the canonical form, so the identity must tell the type itself.
func TestExternalRefsIdentity(t *testing.T) {
	enum := func(symbol string) *EnumSchema {
		s, err := NewEnumSchema("E", "", []string{symbol})
		require.NoError(t, err)
		return s
	}

	tests := []struct {
		name    string
		schema  func(enum *EnumSchema) Schema
		defines bool
	}{
		{name: "primitive", schema: func(*EnumSchema) Schema { return NewPrimitiveSchema(Int, nil) }, defines: true},
		{name: "definition", schema: func(e *EnumSchema) Schema { return e }, defines: true},
		{name: "external ref", schema: func(e *EnumSchema) Schema { return NewArraySchema(NewRefSchema(e)) }},
		{
			name: "ref after definition",
			schema: func(e *EnumSchema) Schema {
				return mustNewUnion(t, NewArraySchema(e), NewMapSchema(NewRefSchema(e)))
			},
			defines: true,
		},
		{
			name: "duplicate external ref",
			schema: func(e *EnumSchema) Schema {
				return mustNewUnion(t, NewArraySchema(NewRefSchema(e)), NewMapSchema(NewRefSchema(e)))
			},
		},
		{
			name: "transitive external ref",
			schema: func(e *EnumSchema) Schema {
				inner, err := NewRecordSchema("I", "", []*Field{mustNewField(t, "e", NewRefSchema(e))})
				require.NoError(t, err)
				return NewArraySchema(NewRefSchema(inner))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := tt.schema(enum("A"))
			assert.Equal(t, schema.CacheFingerprint(), tt.schema(enum("A")).CacheFingerprint(), "the same schema again")
			if tt.defines {
				assert.Equal(t, schema.Fingerprint(), schema.CacheFingerprint())
				return
			}

			other := tt.schema(enum("B"))
			require.Equal(t, schema.Fingerprint(), other.Fingerprint())
			assert.NotEqual(t, schema.CacheFingerprint(), other.CacheFingerprint())
		})
	}
}

func TestExternalRefsIdentity_RecursiveRecord(t *testing.T) {
	schema, err := Parse(`{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]}]}`)
	require.NoError(t, err)

	assert.Equal(t, schema.Fingerprint(), schema.CacheFingerprint())
}

// Two resolved schemas can differ only in where resolving changed them: their
// text and their writers' text are the same, as these writers only name T.
func TestCodecIdentity_TellsWhereResolvingChangedASchema(t *testing.T) {
	parse := func(schema string) NamedSchema {
		s, err := ParseWithCache(schema, "", &SchemaCache{})
		require.NoError(t, err)
		return s.(NamedSchema)
	}
	// pair names a type T in each of its two fields, one version in each.
	pair := func(first, second string) Schema {
		rec, err := NewRecordSchema("Pair", "", []*Field{
			mustNewField(t, "first", NewRefSchema(parse(first))),
			mustNewField(t, "second", NewRefSchema(parse(second))),
		})
		require.NoError(t, err)
		return rec
	}
	const long = `{"type":"record","name":"T","fields":[{"name":"n","type":"long"}]}`
	const double = `{"type":"record","name":"T","fields":[{"name":"n","type":"double"}]}`
	const ab = `{"type":"enum","name":"T","symbols":["A","B"]}`
	const ba = `{"type":"enum","name":"T","symbols":["B","A"]}`
	const both = `{"type":"record","name":"T","fields":[{"name":"n","type":"long"},{"name":"s","type":"string"}]}`

	for _, tc := range []struct{ name, readerA, readerB, writerA, writerB string }{
		{"a promoted number", double, double, long, double},
		{"an enum's symbols", ab, ab, ba, ab},
		{"a skipped field", long, both, both, both},
	} {
		one, err := NewSchemaCompatibility().Resolve(pair(tc.readerA, tc.readerB), pair(tc.writerA, tc.writerB))
		require.NoError(t, err, tc.name)
		other, err := NewSchemaCompatibility().Resolve(pair(tc.readerB, tc.readerA), pair(tc.writerB, tc.writerA))
		require.NoError(t, err, tc.name)
		require.Equal(t, one.Fingerprint(), other.Fingerprint(), tc.name)
		assert.NotEqual(t, one.CacheFingerprint(), other.CacheFingerprint(), tc.name)
	}
}

func mustNewField(t *testing.T, name string, typ Schema) *Field {
	t.Helper()

	f, err := NewField(name, typ)
	require.NoError(t, err)
	return f
}

func mustNewUnion(t *testing.T, types ...Schema) *UnionSchema {
	t.Helper()

	u, err := NewUnionSchema(types)
	require.NoError(t, err)
	return u
}

// Each of these differs from the others in what a codec reads, and none of the
// records in its canonical form, but for the error.
func TestCodecIdentity_TellsWhatCodecsRead(t *testing.T) {
	record := func(kind, a, b string) string {
		return `{"type":"` + kind + `","name":"R","fields":[{"name":"a","type":"int"` + a + `},{"name":"b","type":"int"` + b + `}]}`
	}
	enum := func(more string) string {
		return `{"type":"enum","name":"E","symbols":["A","B"]` + more + `}`
	}
	parse := func(schema string) Schema {
		s, err := ParseWithCache(schema, "", &SchemaCache{})
		require.NoError(t, err)
		return s
	}

	identities := map[[32]byte]string{}
	for name, schema := range map[string]string{
		"a record":                     record("record", "", ""),
		"a default":                    record("record", `,"default":1`, ""),
		"another default":              record("record", `,"default":2`, ""),
		"a default of another field":   record("record", "", `,"default":1`),
		"an error with a default":      record("error", `,"default":1`, ""),
		"an alias":                     record("record", `,"aliases":["c"]`, ""),
		"another alias":                record("record", `,"aliases":["d"]`, ""),
		"an alias of another field":    record("record", "", `,"aliases":["c"]`),
		"two aliases":                  record("record", `,"aliases":["c","d"]`, ""),
		"two aliases in another order": record("record", `,"aliases":["d","c"]`, ""),
		"an enum":                      enum(""),
		"an enum with a default":       enum(`,"default":"A"`),
		"an enum with another default": enum(`,"default":"B"`),
	} {
		identity := parse(schema).CacheFingerprint()
		assert.Empty(t, identities[identity], "the identity of %s", name)
		identities[identity] = name
		assert.Equal(t, identity, parse(schema).CacheFingerprint(), "%s, parsed again", name)
		documented := strings.Replace(schema, `,"name"`, `,"doc":"d","aliases":["Old"],"name"`, 1)
		assert.Equal(t, identity, parse(documented).CacheFingerprint(), "%s, with what no codec reads", name)
	}
}

// wholePart is a type or a field of a schema, with every part of it set.
type wholePart struct {
	schema Schema
	part   any
}

func wholeParts(t *testing.T) []wholePart {
	t.Helper()

	props, aliases, doc := WithProps(map[string]any{"p": 1.0}), WithAliases([]string{"Old"}), WithDoc("d")
	null, date := NewNullSchema(props), NewPrimitiveLogicalSchema(Date)
	decimal := NewDecimalLogicalSchema(4, 2)
	primitive, dated := NewPrimitiveSchema(Bytes, decimal, props), NewPrimitiveSchema(Int, date)
	primitive.encodedType = String
	field, err := NewField("f", NewPrimitiveSchema(Int, nil), aliases, doc, props, WithDefault(1), WithOrder(Desc))
	require.NoError(t, err)
	field.action = FieldIgnore
	record, err := NewErrorRecordSchema("R", "n", []*Field{field}, aliases, doc, props)
	require.NoError(t, err)
	enum, err := NewEnumSchema("E", "n", []string{"A"}, aliases, doc, props, WithDefault("A"))
	require.NoError(t, err)
	enum.encodedSymbols = []string{"B"}
	fixed, err := NewFixedSchema("F", "n", 2, decimal, aliases, props)
	require.NoError(t, err)
	ref := NewRefSchema(enum)

	parts := []wholePart{{primitive, decimal}, {dated, date}, {record, field}}
	for _, schema := range []Schema{
		null, primitive, record, enum, fixed, ref,
		NewArraySchema(null, props), NewMapSchema(null, props), mustNewUnion(t, null, primitive),
	} {
		parts = append(parts, wholePart{schema, schema})
	}
	return parts
}

// Type converters can read every part of a schema, and codecs all but a few. A
// part that a type or a field is given later must be told as well, unless it
// only keeps what follows from the others.
func TestCodecIdentity_TellsEveryPartOfASchema(t *testing.T) {
	kept := []string{"namespace", "fingerprint", "cache", "converted", "defSize", "encodedDef", "places"}
	forConverters := []string{"props", "doc", "order"}
	another, err := NewFixedSchema("Another", "", 1, nil)
	require.NoError(t, err)

	for i, whole := range wholeParts(t) {
		typ := reflect.TypeOf(whole.part).Elem()
		for _, part := range reflect.VisibleFields(typ) {
			if part.Anonymous || slices.Contains(kept, part.Name) {
				continue
			}
			other := wholeParts(t)[i]
			field := reflect.ValueOf(other.part).Elem().FieldByIndex(part.Index)
			require.False(t, field.IsZero(), "this test must set %s.%s", typ.Name(), part.Name)
			field = reflect.NewAt(part.Type, field.Addr().UnsafePointer()).Elem()
			field.SetZero()
			if part.Type == reflect.TypeFor[Schema]() || part.Type == reflect.TypeFor[NamedSchema]() {
				field.Set(reflect.ValueOf(another))
			}

			same := codecIdentity(whole.schema, true) == codecIdentity(other.schema, true)
			assert.False(t, same, "a type converter can read %s.%s", typ.Name(), part.Name)
			same = codecIdentity(whole.schema, false) == codecIdentity(other.schema, false)
			unread := slices.Contains(forConverters, part.Name) || part.Name == "aliases" && typ != reflect.TypeFor[Field]()
			assert.Equal(t, unread, same, "whether codecs read %s.%s", typ.Name(), part.Name)
		}
	}
}

// Only type converters read docs, so a Config without any keeps one codec for
// all versions of a schema that differ in them alone. A converter that is
// registered after that is given the schema of its value all the same.
func TestConfig_SharesCodecsAcrossDocs(t *testing.T) {
	documented := func(doc string) Schema {
		schema, err := ParseWithCache(`{"type":"record","name":"R","doc":"`+doc+`","fields":[]}`, "", &SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	api := Config{}.Freeze()
	decoder := func(schema Schema) ValDecoder { return api.DecoderOf(schema, reflect2.TypeOf(new(any))) }
	use := func(schema Schema) {
		var value any = map[string]any{}
		data, err := api.Marshal(schema, &value)
		require.NoError(t, err)
		require.NoError(t, api.Unmarshal(schema, data, new(any)))
	}
	first, second := documented("a"), documented("b")
	use(first)
	assert.Same(t, decoder(first), decoder(second))

	var docs []string
	note := func(in any, schema Schema) (any, error) {
		docs = append(docs, schema.(*RecordSchema).Doc())
		return in, nil
	}
	api.RegisterTypeConverters(TypeConversionFuncs{AvroType: Record, EncoderTypeConversion: note, DecoderTypeConversion: note})
	use(second)
	assert.Equal(t, []string{"b", "b"}, docs)
	assert.Same(t, decoder(second), decoder(documented("b")))
}

// The parser takes no scale below 0, and codecs refuse one that a program made.
func TestCodecIdentity_TellsAScaleBelowZero(t *testing.T) {
	decimal := func(scale int) Schema { return NewPrimitiveSchema(Bytes, NewDecimalLogicalSchema(4, scale)) }

	assert.NotEqual(t, decimal(0).CacheFingerprint(), decimal(-1).CacheFingerprint())
}

// A name can be that of a primitive type, which the canonical form writes the
// same way.
func TestCodecIdentity_TellsATypeNamedLikeAPrimitive(t *testing.T) {
	enum, err := NewEnumSchema("int", "", []string{"A"})
	require.NoError(t, err)

	ref := mustNewUnion(t, NewArraySchema(enum), NewMapSchema(NewRefSchema(enum)))
	primitive := mustNewUnion(t, NewArraySchema(enum), NewMapSchema(NewPrimitiveSchema(Int, nil)))
	require.Equal(t, ref.Fingerprint(), primitive.Fingerprint())
	assert.NotEqual(t, ref.CacheFingerprint(), primitive.CacheFingerprint())
}

// A schema put together with the constructors can define two types of one name.
// The canonical form then does not tell which of them a name after that is.
func TestCodecIdentity_TellsWhichOfTwoTypesANameIs(t *testing.T) {
	enum := func(symbols ...string) *EnumSchema {
		s, err := NewEnumSchema("E", "", symbols)
		require.NoError(t, err)
		return s
	}
	first, second := enum("A", "B"), enum("B", "A")
	naming := func(typ NamedSchema) Schema {
		return mustNewUnion(t, NewArraySchema(first), NewMapSchema(second), NewRefSchema(typ))
	}

	require.Equal(t, naming(first).Fingerprint(), naming(second).Fingerprint())
	assert.NotEqual(t, naming(first).CacheFingerprint(), naming(second).CacheFingerprint())
}
