package gen_test

// Regression tests for defects found in the gen package after the fork from
// hamba/avro and iskorotkov/avro. Each test says what went wrong.

import (
	"bytes"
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
