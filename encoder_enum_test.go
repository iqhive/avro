package avro_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncoder_EnumInvalidType(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	err = enc.Encode(27)

	assert.Error(t, err)
}

func TestEncoder_Enum(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	err = enc.Encode("bar")

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

func TestEncoder_EnumInvalidSymbol(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	err = enc.Encode("baz")

	assert.Error(t, err)
}

// The symbols of a long enum are looked up in a map.
func TestEncoder_EnumOfManySymbols(t *testing.T) {
	for _, n := range []int{16, 17, 40} {
		symbols := make([]string, n)
		for i := range symbols {
			symbols[i] = fmt.Sprintf("S%d", i)
		}
		schema, err := avro.NewEnumSchema("many", "", symbols)
		require.NoError(t, err)

		for i, symbol := range symbols {
			for _, value := range []any{symbol, textSymbol{symbol}, appendedSymbol{textSymbol{symbol}}} {
				got, err := avro.Marshal(schema, value)
				require.NoError(t, err)
				assert.Equal(t, []byte{byte(2 * i)}, got)
			}
		}
		_, err = avro.Marshal(schema, "S")
		assert.ErrorContains(t, err, "unknown enum symbol")
	}
}

func TestEncoder_EnumTextMarshaler(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextMarshaler(1)
	err = enc.Encode(m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

// symbolText is the text of a symbol, ready made.
type symbolText []byte

func (s symbolText) MarshalText() ([]byte, error) { return s, nil }

func TestEncoder_EnumTextMarshalerCopiesNoSymbol(t *testing.T) {
	// Go needs no memory to copy a string of up to 32 bytes.
	long := strings.Repeat("a", 33)
	schema, err := avro.ParseWithCache(`{"type":"enum","name":"test","symbols":["a","`+long+`"]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	allocs := func(symbol string) float64 {
		var value any = symbolText(symbol)
		return testing.AllocsPerRun(100, func() {
			_, err := avro.Marshal(schema, value)
			require.NoError(t, err)
		})
	}

	assert.Equal(t, allocs("a"), allocs(long))
}

func TestEncoder_EnumTextMarshalerPtr(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextMarshaler(1)
	err = enc.Encode(&m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

func TestEncoder_EnumTextMarshalerObj(t *testing.T) {
	defer ConfigTeardown()

	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type":"enum", "name": "test1", "symbols": ["foo", "bar"]}}
    ]
}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumMarshlaerObj{A: testEnumTextMarshaler(1)}
	err = enc.Encode(&m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

func TestEncoder_EnumTextMarshalerInvalidSymbol(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextMarshaler(2)
	err = enc.Encode(m)

	assert.Error(t, err)
}

func TestEncoder_EnumTextMarshalerNil(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	var m *testEnumTextMarshaler
	err = enc.Encode(m)

	assert.Error(t, err)
}

func TestEncoder_EnumTextMarshalerError(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextMarshaler(3)
	err = enc.Encode(m)

	assert.Error(t, err)
}

type testEnumMarshlaerObj struct {
	A testEnumTextMarshaler `avro:"a"`
}

type testEnumTextMarshaler int

func (m *testEnumTextMarshaler) MarshalText() ([]byte, error) {
	switch *m {
	case 0:
		return []byte("foo"), nil
	case 1:
		return []byte("bar"), nil
	case 2:
		return []byte("baz"), nil
	default:
		return nil, errors.New("unknown symbol")
	}
}

type testEnumTextAppender int

func (m *testEnumTextAppender) AppendText(b []byte) ([]byte, error) {
	switch *m {
	case 0:
		return append(b, "foo"...), nil
	case 1:
		return append(b, "bar"...), nil
	case 2:
		return append(b, "baz"...), nil
	default:
		return nil, errors.New("unknown symbol")
	}
}

func (m *testEnumTextAppender) MarshalText() ([]byte, error) {
	b, err := m.AppendText(nil)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func TestEncoder_EnumTextAppender(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextAppender(1)
	err = enc.Encode(&m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

func TestEncoder_EnumTextAppenderValue(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextAppender(1)
	err = enc.Encode(m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

type testEnumTextAppenderValRcv int

func (m testEnumTextAppenderValRcv) AppendText(b []byte) ([]byte, error) {
	switch m {
	case 0:
		return append(b, "foo"...), nil
	case 1:
		return append(b, "bar"...), nil
	}
	return nil, errors.New("unknown symbol")
}

func TestEncoder_EnumTextAppenderValueReceiver(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextAppenderValRcv(1)
	err = enc.Encode(m)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, buf.Bytes())
}

func TestEncoder_EnumTextAppenderInvalidSymbol(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextAppender(2)
	err = enc.Encode(&m)

	assert.Error(t, err)
}

func TestEncoder_EnumTextAppenderNil(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	var m *testEnumTextAppender
	err = enc.Encode(m)

	assert.Error(t, err)
}

func TestEncoder_EnumTextAppenderError(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`
	buf := bytes.NewBuffer([]byte{})
	enc, err := avro.NewEncoder(schema, buf)
	require.NoError(t, err)

	m := testEnumTextAppender(3)
	err = enc.Encode(&m)

	assert.Error(t, err)
}
