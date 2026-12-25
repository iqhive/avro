package schemax_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/internal/schemax"
)

func field(t *testing.T, name string, typ avro.Schema) *avro.Field {
	t.Helper()
	f, err := avro.NewField(name, typ)
	require.NoError(t, err)
	return f
}

func record(t *testing.T, name string, fields ...*avro.Field) *avro.RecordSchema {
	t.Helper()
	rec, err := avro.NewRecordSchema(name, "schemax", fields)
	require.NoError(t, err)
	return rec
}

func TestComplete(t *testing.T) {
	long := avro.NewPrimitiveSchema(avro.Long, nil)
	money := record(t, "Money", field(t, "amount", long))
	line := record(t, "Line", field(t, "price", avro.NewRefSchema(money)))
	const (
		moneyJSON = `{"name":"schemax.Money","type":"record","fields":[{"name":"amount","type":"long"}]}`
		lineJSON  = `{"name":"schemax.Line","type":"record","fields":[{"name":"price","type":` + moneyJSON + `}]}`
	)
	union, err := avro.NewUnionSchema([]avro.Schema{avro.NewNullSchema(), avro.NewRefSchema(money), avro.NewRefSchema(line)})
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		schema avro.Schema
		want   string
	}{
		"a reference":            {avro.NewRefSchema(line), lineJSON},
		"a record":               {line, lineJSON},
		"an array":               {avro.NewArraySchema(avro.NewRefSchema(line)), `{"type":"array","items":` + lineJSON + `}`},
		"a map":                  {avro.NewMapSchema(line), `{"type":"map","values":` + lineJSON + `}`},
		"a union":                {union, `["null",` + moneyJSON + `,{"name":"schemax.Line","type":"record","fields":[{"name":"price","type":"schemax.Money"}]}]`},
		"named ahead":            {record(t, "R", field(t, "a", avro.NewRefSchema(money)), field(t, "b", money)), `{"name":"schemax.R","type":"record","fields":[{"name":"a","type":` + moneyJSON + `},{"name":"b","type":"schemax.Money"}]}`},
		"defined twice":          {record(t, "R", field(t, "a", money), field(t, "b", money)), `{"name":"schemax.R","type":"record","fields":[{"name":"a","type":` + moneyJSON + `},{"name":"b","type":"schemax.Money"}]}`},
		"a primitive type":       {long, `"long"`},
		"a type defined in time": {record(t, "R", field(t, "a", money), field(t, "b", avro.NewRefSchema(money))), `{"name":"schemax.R","type":"record","fields":[{"name":"a","type":` + moneyJSON + `},{"name":"b","type":"schemax.Money"}]}`},
	} {
		t.Run(name, func(t *testing.T) {
			before, err := json.Marshal(tc.schema)
			require.NoError(t, err)

			got, err := schemax.Complete(tc.schema, &avro.SchemaCache{})
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.String())
			_, err = avro.ParseWithCache(got.String(), "", &avro.SchemaCache{})
			require.NoError(t, err)

			after, err := json.Marshal(tc.schema)
			require.NoError(t, err)
			assert.Equal(t, string(before), string(after), "the schema given")
		})
	}
}

func TestComplete_ReturnsACompleteSchemaItself(t *testing.T) {
	schema, err := avro.ParseWithCache(`{"type":"record","name":"schemax.Node","fields":[
		{"name":"kind","type":{"type":"enum","name":"schemax.Kind","symbols":["A"]}},
		{"name":"next","type":["null","schemax.Node"]},{"name":"was","type":{"type":"array","items":"schemax.Kind"}}]}`,
		"", &avro.SchemaCache{})
	require.NoError(t, err)

	got, err := schemax.Complete(schema, &avro.SchemaCache{})
	require.NoError(t, err)
	assert.Same(t, schema, got)
}

func TestComplete_UnlikeTypesOfOneName(t *testing.T) {
	money := record(t, "Money", field(t, "amount", avro.NewPrimitiveSchema(avro.Long, nil)))
	other := record(t, "Money", field(t, "amount", avro.NewPrimitiveSchema(avro.Int, nil)))

	_, err := schemax.Complete(record(t, "R", field(t, "a", avro.NewRefSchema(money)), field(t, "b", avro.NewRefSchema(other))), &avro.SchemaCache{})
	assert.ErrorContains(t, err, "schemax.Money")
}

func TestComplete_LeavesKnownTypesNamed(t *testing.T) {
	long := avro.NewPrimitiveSchema(avro.Long, nil)
	money := record(t, "Money", field(t, "amount", long))
	other := record(t, "Money", field(t, "amount", avro.NewPrimitiveSchema(avro.Int, nil)))
	kind := record(t, "Kind", field(t, "n", long))
	line := record(t, "Line", field(t, "price", avro.NewRefSchema(money)))
	both := record(t, "Both", field(t, "price", avro.NewRefSchema(money)), field(t, "kind", avro.NewRefSchema(kind)))
	late := record(t, "Late", field(t, "price", avro.NewRefSchema(money)), field(t, "total", money))

	for name, tc := range map[string]struct {
		schema avro.Schema
		known  avro.Schema
		same   bool
	}{
		"the type it names":              {line, money, true},
		"the type it names, made again":  {line, record(t, "Money", field(t, "amount", long)), true},
		"an unlike type of the name":     {line, other, false},
		"one of the types it names":      {both, money, false},
		"a type that it also defines":    {late, money, false},
		"both, one held by another type": {both, record(t, "All", field(t, "m", money), field(t, "k", kind)), true},
	} {
		t.Run(name, func(t *testing.T) {
			known := schemax.Types(tc.known)
			got, err := schemax.Complete(tc.schema, known)
			require.NoError(t, err)
			if tc.same {
				assert.Same(t, tc.schema, got)
				return
			}
			_, err = avro.ParseWithCache(got.String(), "", &avro.SchemaCache{})
			assert.NoError(t, err)
		})
	}
}
