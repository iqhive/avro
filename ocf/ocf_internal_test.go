package ocf

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
)

// closingCodec counts how often it is closed.
type closingCodec struct {
	NullCodec
	closed int
}

func (c *closingCodec) Close() error {
	c.closed++
	return nil
}

func TestReadSchema_ClosesTheCodecOfARefusedFile(t *testing.T) {
	for _, tc := range []struct {
		name      string
		schema    string
		blocks    []byte
		appending bool
		refused   bool
	}{
		{name: "read", schema: `"long"`},
		{name: "read, schema refused", schema: `"nope"`, refused: true},
		{name: "appended to", schema: `"long"`, appending: true},
		{name: "appended to, schema refused", schema: `"nope"`, appending: true, refused: true},
		{name: "appended to, block cut short", schema: `"long"`, blocks: []byte{2}, appending: true, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec := &closingCodec{}
			h := &ocfHeader{Codec: codec, Meta: map[string][]byte{schemaKey: []byte(tc.schema)}}

			err := h.readSchema(avro.NewReader(bytes.NewReader(tc.blocks), 16), nil, tc.appending)
			if !tc.refused {
				require.NoError(t, err)
				assert.Zero(t, codec.closed)
				return
			}
			require.Error(t, err)
			assert.Equal(t, 1, codec.closed)
		})
	}
}
