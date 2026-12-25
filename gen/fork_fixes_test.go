package gen_test

// Regression tests for defects found in the gen package after the fork from
// hamba/avro and iskorotkov/avro. Each test says what went wrong.

import (
	"bytes"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/gen"
)

// Generator.Reset cleared the record types but not the enum types, so a
// reused generator wrote a later schema's enum with an earlier schema's
// symbols: the code compiled, and values of the later enum decoded into a
// type whose constants did not name them.
func TestFix_GeneratorResetClearsEnums(t *testing.T) {
	g := gen.NewGenerator("fix", nil, gen.WithEnums(true))
	first, err := avro.ParseWithCache(`{"type":"record","name":"A","fields":[
		{"name":"c","type":{"type":"enum","name":"Color","symbols":["RED"]}}]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	g.Parse(first)
	require.NoError(t, g.Write(&bytes.Buffer{}))

	g.Reset()
	second, err := avro.ParseWithCache(`{"type":"record","name":"B","fields":[
		{"name":"c","type":{"type":"enum","name":"Color","symbols":["BLUE","GREEN"]}}]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	g.Parse(second)
	var out bytes.Buffer
	require.NoError(t, g.Write(&out))
	code := out.String()
	assert.Contains(t, code, `"BLUE"`)
	assert.Contains(t, code, `"GREEN"`)
	assert.NotContains(t, code, `"RED"`)
}

// The generator kept the first definition it met of a type and dropped any
// other, which schemas that it parses one after another can hold: the one
// struct had none of the fields that only the other definition has, and
// decoding skipped them. Definitions that are alike are still one type.
func TestFix_GeneratorRefusesASecondUnlikeDefinition(t *testing.T) {
	money := func(typ string) string {
		return `{"type":"record","name":"fixgen.Money","fields":[{"name":"amount","type":` + typ + `}]}`
	}
	const (
		scale2 = `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`
		scale4 = `{"type":"bytes","logicalType":"decimal","precision":9,"scale":4}`
		ok     = `{"type":"enum","name":"fixgen.State","symbols":["OK"]}`
	)
	generate := func(first, second string, opts ...gen.OptsFunc) (string, error) {
		g := gen.NewGenerator("fix", nil, opts...)
		for i, typ := range []string{first, second} {
			name := []string{"Order", "Invoice"}[i]
			schema, err := avro.ParseWithCache(`{"type":"record","name":"fixgen.`+name+`","fields":[
				{"name":"total","type":`+typ+`}]}`, "", &avro.SchemaCache{})
			require.NoError(t, err)
			g.Parse(schema)
		}
		var out bytes.Buffer
		err := g.Write(&out)
		return out.String(), err
	}

	for _, tc := range []struct{ what, first, second string }{
		{"a field more", money(`"long"`), `{"type":"record","name":"fixgen.Money","fields":[
			{"name":"amount","type":"long"},{"name":"currency","type":"string"}]}`},
		{"a field's name", money(`"long"`), strings.Replace(money(`"long"`), "amount", "cents", 1)},
		{"a field's type", money(`"long"`), money(`"int"`)},
		{"a logical type", money(`"long"`), money(`{"type":"long","logicalType":"timestamp-millis"}`)},
		{"a decimal's scale", money(scale2), money(scale4)},
		{"an array's items", money(`{"type":"array","items":"long"}`), money(`{"type":"array","items":"int"}`)},
		{"a map's values", money(`{"type":"map","values":"long"}`), money(`{"type":"map","values":"int"}`)},
		{"a union's types", money(`["null","long","string"]`), money(`["null","long","bytes"]`)},
		{"an enum's symbols", money(ok), money(strings.Replace(ok, "OK", "PAID", 1))},
		{"a fixed type's size", money(`{"type":"fixed","name":"fixgen.F","size":2}`), money(`{"type":"fixed","name":"fixgen.F","size":3}`)},
		{"an error", money(`"long"`), strings.Replace(money(`"long"`), "record", "error", 1)},
	} {
		for _, encoders := range []bool{false, true} {
			_, err := generate(tc.first, tc.second, gen.WithEncoders(encoders))
			assert.ErrorContains(t, err, "fixgen.Money", tc.what)
			_, err = generate(tc.second, tc.first, gen.WithEncoders(encoders))
			assert.ErrorContains(t, err, "fixgen.Money", "%s, the other way round", tc.what)
		}
	}

	_, err := generate(ok, strings.Replace(ok, "OK", "PAID", 1), gen.WithEnums(true))
	assert.ErrorContains(t, err, "fixgen.State", "an enum that becomes a Go type")
	_, err = generate(ok, strings.Replace(ok, "OK", "PAID", 1))
	assert.NoError(t, err, "an enum that becomes a string")

	// What changes neither a value nor its Go type, and a type that one schema
	// defines within the other type and the other schema ahead of it.
	for _, tc := range []struct{ what, first, second string }{
		{"the same", money(`"long"`), money(`"long"`)},
		{"docs, defaults, aliases, order and properties", money(`"long"`), `{"type":"record","name":"fixgen.Money","doc":"d",
			"aliases":["Cash"],"x":1,"fields":[{"name":"amount","type":"long","doc":"d","default":1,"aliases":["a"],"order":"ignore","x":1}]}`},
		{"where a nested type is defined", money(ok), `["null",` + ok + `,{"type":"record","name":"fixgen.Money","fields":[
			{"name":"amount","type":"fixgen.State"}]}]`},
	} {
		for _, enums := range []bool{false, true} {
			code, err := generate(tc.first, tc.second, gen.WithEnums(enums))
			if assert.NoError(t, err, tc.what) {
				assert.Equal(t, 1, strings.Count(code, "type Money struct"), tc.what)
			}
		}
	}
}

// With encoders, the generated code parses each record's schema as its package
// starts. A record within another could name a type that is defined outside it,
// such as an enum or the record around it, and the program then panicked.
func TestFix_GeneratedEncodersNameNoUnknownType(t *testing.T) {
	for name, tc := range map[string]struct {
		schema  string
		records int
	}{
		"an enum, a fixed type and a record": {`{"type":"record","name":"fixgen.whole.Order","fields":[
			{"name":"state","type":{"type":"enum","name":"fixgen.whole.State","symbols":["OK"]}},
			{"name":"key","type":{"type":"fixed","name":"fixgen.whole.Key","size":2}},
			{"name":"total","type":{"type":"record","name":"fixgen.whole.Money","fields":[{"name":"state","type":"fixgen.whole.State"}]}},
			{"name":"line","type":["null",{"type":"record","name":"fixgen.whole.Line","fields":[
				{"name":"key","type":"fixgen.whole.Key"},{"name":"price","type":"fixgen.whole.Money"}]}]}]}`, 3},
		"the record around it": {`{"type":"record","name":"fixgen.whole.Node","fields":[
			{"name":"edge","type":["null",{"type":"record","name":"fixgen.whole.Edge","fields":[
				{"name":"to","type":["null","fixgen.whole.Node"]}]}]}]}`, 2},
	} {
		schema, err := avro.ParseWithCache(tc.schema, "", &avro.SchemaCache{})
		require.NoError(t, err)

		for _, full := range []bool{false, true} {
			g := gen.NewGenerator("fix", nil, gen.WithEncoders(true), gen.WithFullSchema(full))
			g.Parse(schema)
			var out bytes.Buffer
			require.NoError(t, g.Write(&out))

			parsed := regexp.MustCompile("avro.MustParse\\(`(.*)`\\)").FindAllStringSubmatch(out.String(), -1)
			require.Len(t, parsed, tc.records, name)
			cache := &avro.SchemaCache{}
			for _, text := range parsed {
				_, err := avro.ParseWithCache(text[1], "", cache)
				assert.NoError(t, err, "%s: %s", name, text[1])
			}
		}
	}
}
