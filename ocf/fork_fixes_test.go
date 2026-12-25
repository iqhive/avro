package ocf_test

// Regression tests for defects found in the ocf package after the fork from
// hamba/avro and iskorotkov/avro. Each test says what went wrong.

import (
	"bytes"
	"errors"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/ocf"
)

var errFixReset = errors.New("connection reset by peer")

// failAt serves data and fails with err once off bytes have been served.
type failAt struct {
	data []byte
	off  int
	pos  int
	err  error
}

func (r *failAt) Read(p []byte) (int, error) {
	if r.pos >= r.off {
		return 0, r.err
	}
	n := copy(p, r.data[r.pos:min(r.off, len(r.data))])
	r.pos += n
	return n, nil
}

// threeBlockFile writes six longs in blocks of two with codec and returns the
// file, where its header ends, and where the header and each block end.
func threeBlockFile(t *testing.T, codec ocf.CodecName) (file []byte, header int, ends map[int]bool) {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(`"long"`, &buf, ocf.WithBlockLength(2), ocf.WithCodec(codec))
	require.NoError(t, err)
	for v := range int64(6) {
		require.NoError(t, enc.Encode(v*1000))
	}
	require.NoError(t, enc.Close())
	file = buf.Bytes()

	sync := file[len(file)-16:]
	ends = map[int]bool{}
	for i := 0; i+16 <= len(file); i++ {
		if bytes.Equal(file[i:i+16], sync) {
			ends[i+16] = true
		}
	}
	require.Len(t, ends, 4, "the header's sync marker and three blocks'")
	header = bytes.Index(file, sync) + 16
	return file, header, ends
}

// readAll decodes every long in r and returns how many it read and the error
// that ended it.
func readAll(t *testing.T, r io.Reader) (int, error) {
	t.Helper()
	dec, err := ocf.NewDecoder(r)
	require.NoError(t, err)
	n := 0
	for dec.HasNext() {
		var v int64
		if err := dec.Decode(&v); err != nil {
			return n, err
		}
		n++
	}
	return n, dec.Error()
}

// A reader error met between blocks, in a block's count or size, or in its
// sync marker was replaced by "decoder: invalid block", so a transient
// failure (a reset connection, a cancelled request) read as a corrupt file.
// Only an error inside a block's data was kept.
func TestFix_DecoderKeepsReaderErrorsOutsideBlockData(t *testing.T) {
	for _, codec := range []ocf.CodecName{ocf.Null, ocf.Deflate, ocf.Snappy, ocf.ZStandard} {
		file, header, _ := threeBlockFile(t, codec)
		for off := header; off < len(file); off++ {
			_, err := readAll(t, &failAt{data: file, off: off, err: errFixReset})
			assert.ErrorIs(t, err, errFixReset, "%s: the reader failed %d bytes after the header", codec, off-header)
		}
	}
}

// A file cut anywhere but between two blocks must read as truncated
// (io.ErrUnexpectedEOF), but a cut between blocks, in a block's count or
// size, or in its sync marker read as "decoder: invalid block". A cut
// between blocks is still the clean end of the file.
func TestFix_DecoderReportsTruncationOutsideBlockData(t *testing.T) {
	file, header, ends := threeBlockFile(t, ocf.Null)
	for off := header; off < len(file); off++ {
		n, err := readAll(t, bytes.NewReader(file[:off]))
		if ends[off] {
			assert.NoError(t, err, "cut between blocks, %d bytes after the header", off-header)
			continue
		}
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut %d bytes after the header, after %d records", off-header, n)
	}

	// A sync marker read in full that differs is still a corrupt block.
	bad := bytes.Clone(file)
	for off := range ends {
		if off > header {
			bad[off-1] ^= 0xff
			break
		}
	}
	_, err := readAll(t, bytes.NewReader(bad))
	assert.ErrorContains(t, err, "decoder: invalid block")

	// Appending to a file reads its blocks the same way.
	for off := header; off < len(file); off++ {
		if ends[off] {
			continue
		}
		path := filepath.Join(t.TempDir(), "cut.avro")
		require.NoError(t, os.WriteFile(path, file[:off], 0o600))
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = ocf.NewEncoder(`"long"`, f)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "append to a file cut %d bytes after the header", off-header)
		require.NoError(t, f.Close())
	}
}

// A decoder that shares avro.DefaultSchemaCache, as every decoder did, lets a
// file name the application's types without defining them, and parsing it
// rewrote the application's schemas: its String no longer defined the types it
// names, and the writes raced with the application's own use of them.
func TestFix_OpeningAFileLeavesTheApplicationsSchemasAlone(t *testing.T) {
	x := avro.MustParse(`{"type":"record","name":"X","namespace":"ocffix.app","fields":[
		{"name":"y","type":{"type":"record","name":"Y","fields":[{"name":"a","type":"int"}]}}]}`)
	before := x.String()

	header := ocf.Header{
		Magic: [4]byte{'O', 'b', 'j', 1},
		Meta: map[string][]byte{
			"avro.schema": []byte(`{"type":"record","name":"ocffix.app.Z","fields":[
				{"name":"y","type":"ocffix.app.Y"},{"name":"x","type":"ocffix.app.X"}]}`),
			"avro.codec": []byte("null"),
		},
	}
	file, err := avro.Marshal(ocf.HeaderSchema, header)
	require.NoError(t, err)
	_, err = ocf.NewDecoder(bytes.NewReader(file), ocf.WithDecoderSchemaCache(avro.DefaultSchemaCache))
	require.NoError(t, err)
	assert.Equal(t, before, x.String())
}

// One record that failed to encode broke an ocf.Encoder for good: every later
// Encode returned the first error, so a writer that skipped a bad record
// stopped writing the file. A failed record now fails only itself, and none
// of its bytes reach the file.
func TestFix_EncoderCarriesOnAfterAFailedRecord(t *testing.T) {
	type pair struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(`{"type":"record","name":"ocffix.Pair","fields":[
		{"name":"a","type":"long"},{"name":"b","type":{"type":"enum","name":"Sym","symbols":["X","Y"]}}]}`, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(pair{A: 1, B: "X"}))
	require.Error(t, enc.Encode(pair{A: 2, B: "Z"}), "b is not a symbol")
	require.NoError(t, enc.Encode(pair{A: 3, B: "Y"}), "the record after the failed one")
	require.NoError(t, enc.Close())

	dec, err := ocf.NewDecoder(&buf)
	require.NoError(t, err)
	var got []pair
	for dec.HasNext() {
		var p pair
		require.NoError(t, dec.Decode(&p))
		got = append(got, p)
	}
	require.NoError(t, dec.Error())
	assert.Equal(t, []pair{{A: 1, B: "X"}, {A: 3, B: "Y"}}, got)
}

// headerFile returns a container file that holds a header and no blocks.
func headerFile(t *testing.T, schema, codec string) []byte {
	t.Helper()
	file, err := avro.Marshal(ocf.HeaderSchema, ocf.Header{
		Magic: [4]byte{'O', 'b', 'j', 1},
		Meta:  map[string][]byte{"avro.schema": []byte(schema), "avro.codec": []byte(codec)},
	})
	require.NoError(t, err)
	return file
}

// openOnDisk writes file to disk and opens it to read and write, as an encoder
// that appends to it wants it.
func openOnDisk(t *testing.T, file []byte) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file.avro")
	require.NoError(t, os.WriteFile(path, file, 0o600))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// Opening a file, to read it or to append to it, parsed its schema into
// avro.DefaultSchemaCache. A file from anyone that defined a type by the name
// of one of the application's replaced the type there, so the next schema the
// application parsed that named it got the file's definition, with no error.
func TestFix_AFileCannotReplaceTheApplicationsTypes(t *testing.T) {
	file := headerFile(t, `{"type":"record","name":"ocffix.trust.Order","fields":[
		{"name":"id","type":"long"},{"name":"x","type":"long"}]}`, "null")

	for name, open := range map[string]func(t *testing.T) error{
		"to read": func(*testing.T) error {
			_, err := ocf.NewDecoder(bytes.NewReader(file))
			return err
		},
		"to append": func(t *testing.T) error {
			_, err := ocf.NewEncoder(`"long"`, openOnDisk(t, file))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			order := avro.MustParse(`{"type":"record","name":"ocffix.trust.Order","fields":[{"name":"id","type":"string"}]}`)
			require.NoError(t, open(t))

			basket, err := avro.Parse(`{"type":"record","name":"ocffix.trust.Basket","fields":[
				{"name":"order","type":"ocffix.trust.Order"}]}`)
			require.NoError(t, err)
			assert.Equal(t, order.String(), basket.(*avro.RecordSchema).Fields()[0].Type().String())
		})
	}
}

// A file refused after its schema was parsed, for its codec or for a block cut
// short, left its types in the schema cache.
func TestFix_ARefusedFileLeavesNoTypesBehind(t *testing.T) {
	const schema = `{"type":"record","name":"ocffix.refused.T","fields":[{"name":"a","type":"int"}]}`
	unknownCodec := headerFile(t, schema, "no-such-codec")
	cutShort := append(headerFile(t, schema, "null"), 2) // a block's count, and no more

	read := func(file []byte) func(*testing.T, *avro.SchemaCache) error {
		return func(_ *testing.T, cache *avro.SchemaCache) error {
			_, err := ocf.NewDecoder(bytes.NewReader(file), ocf.WithDecoderSchemaCache(cache))
			return err
		}
	}
	appendTo := func(file []byte) func(*testing.T, *avro.SchemaCache) error {
		return func(t *testing.T, cache *avro.SchemaCache) error {
			_, err := ocf.NewEncoder(`"long"`, openOnDisk(t, file), ocf.WithEncoderSchemaCache(cache))
			return err
		}
	}
	for name, open := range map[string]func(*testing.T, *avro.SchemaCache) error{
		"reading, unknown codec":     read(unknownCodec),
		"appending, unknown codec":   appendTo(unknownCodec),
		"appending, block cut short": appendTo(cutShort),
	} {
		t.Run(name, func(t *testing.T) {
			cache := &avro.SchemaCache{}
			require.Error(t, open(t, cache))
			assert.Nil(t, cache.Get("ocffix.refused.T"))
		})
	}
}

// The header was read and written with the config meant for the records, and
// its Go struct has avro tags only. With any other Config.TagKey a new file
// failed with "missing required field", and a good file was refused as "invalid
// avro file".
func TestFix_TheHeaderDoesNotUseTheRecordsTagKey(t *testing.T) {
	const schema = `{"type":"record","name":"ocffix.Tagged","fields":[{"name":"a","type":"long"}]}`
	type byJSON struct {
		A int64 `json:"a"`
	}
	type byAvro struct {
		A int64 `avro:"a"`
	}
	jsonTags := avro.Config{TagKey: "json"}.Freeze()

	var file bytes.Buffer
	enc, err := ocf.NewEncoder(schema, &file)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(byAvro{A: 1}))
	require.NoError(t, enc.Close())

	records := func(t *testing.T, r io.Reader) []int64 {
		t.Helper()
		dec, err := ocf.NewDecoder(r)
		require.NoError(t, err)
		var got []int64
		for dec.HasNext() {
			var rec byAvro
			require.NoError(t, dec.Decode(&rec))
			got = append(got, rec.A)
		}
		require.NoError(t, dec.Error())
		return got
	}

	t.Run("reading", func(t *testing.T) {
		dec, err := ocf.NewDecoder(bytes.NewReader(file.Bytes()), ocf.WithDecoderConfig(jsonTags))
		require.NoError(t, err)
		require.True(t, dec.HasNext())
		var rec byJSON
		require.NoError(t, dec.Decode(&rec))
		assert.Equal(t, byJSON{A: 1}, rec)
	})

	t.Run("appending", func(t *testing.T) {
		f := openOnDisk(t, file.Bytes())
		enc, err := ocf.NewEncoder(schema, f, ocf.WithEncodingConfig(jsonTags))
		require.NoError(t, err)
		require.NoError(t, enc.Encode(byJSON{A: 2}))
		require.NoError(t, enc.Close())

		_, err = f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 2}, records(t, f))
	})

	t.Run("writing", func(t *testing.T) {
		var first, second bytes.Buffer
		enc, err := ocf.NewEncoder(schema, &first, ocf.WithEncodingConfig(jsonTags))
		require.NoError(t, err)
		require.NoError(t, enc.Encode(byJSON{A: 3}))
		require.NoError(t, enc.Reset(&second))
		require.NoError(t, enc.Encode(byJSON{A: 4}))
		require.NoError(t, enc.Close())

		assert.Equal(t, []int64{3}, records(t, &first))
		assert.Equal(t, []int64{4}, records(t, &second), "the file after Reset")
	})

	t.Run("as the application's default", func(t *testing.T) {
		old := avro.DefaultConfig
		avro.DefaultConfig = jsonTags
		t.Cleanup(func() { avro.DefaultConfig = old })

		var file bytes.Buffer
		enc, err := ocf.NewEncoder(schema, &file)
		require.NoError(t, err)
		require.NoError(t, enc.Encode(byJSON{A: 5}))
		require.NoError(t, enc.Close())

		dec, err := ocf.NewDecoder(&file)
		require.NoError(t, err)
		require.True(t, dec.HasNext())
		var rec byJSON
		require.NoError(t, dec.Decode(&rec))
		assert.Equal(t, byJSON{A: 5}, rec)
	})
}

// The header counted towards the depth allowed to the records. It is a record
// that holds a map, two levels, so a Config.MaxDepth of 1, which flat records
// need no more than, refused every file.
func TestFix_TheHeaderDoesNotUseTheRecordsDepth(t *testing.T) {
	type flat struct {
		A int64 `avro:"a"`
	}
	oneLevel := avro.Config{MaxDepth: 1}.Freeze()

	var file bytes.Buffer
	enc, err := ocf.NewEncoder(`{"type":"record","name":"ocffix.Flat","fields":[{"name":"a","type":"long"}]}`,
		&file, ocf.WithEncodingConfig(oneLevel))
	require.NoError(t, err)
	require.NoError(t, enc.Encode(flat{A: 1}))
	require.NoError(t, enc.Close())

	dec, err := ocf.NewDecoder(&file, ocf.WithDecoderConfig(oneLevel))
	require.NoError(t, err)
	require.True(t, dec.HasNext())
	var rec flat
	require.NoError(t, dec.Decode(&rec))
	assert.Equal(t, flat{A: 1}, rec)
}

// The header holds the schema as it prints, and one that comes from a cache, or
// out of another schema, can name a type that it does not define. A file of
// such a schema could not be read, but by a program whose shared cache held the
// type.
func TestFix_TheHeaderDefinesEveryTypeItNames(t *testing.T) {
	cache := &avro.SchemaCache{}
	order, err := avro.ParseWithCache(`{"type":"record","name":"ocffix.whole.Order","fields":[
		{"name":"total","type":{"type":"record","name":"ocffix.whole.Money","fields":[
			{"name":"state","type":{"type":"enum","name":"ocffix.whole.State","doc":"Whether it is paid.","symbols":["OK","PAID"]}},
			{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2},"default":"\u0001"}]}},
		{"name":"paid","type":["null","ocffix.whole.Money"]},
		{"name":"line","type":{"type":"record","name":"ocffix.whole.Line","aliases":["Row"],"fields":[
			{"name":"price","type":"ocffix.whole.Money"},{"name":"next","type":["null","ocffix.whole.Line"]}]}},
		{"name":"lines","type":{"type":"array","items":"ocffix.whole.Line"}},
		{"name":"states","type":{"type":"map","values":"ocffix.whole.State"}}]}`, "", cache)
	require.NoError(t, err)
	part := func(field int) avro.Schema { return order.(*avro.RecordSchema).Fields()[field].Type() }

	money := map[string]any{"state": "PAID", "amount": big.NewRat(5, 4)}
	line := map[string]any{"price": money, "next": nil}
	for name, tc := range map[string]struct {
		schema avro.Schema
		value  any
	}{
		"a type of a cache": {cache.Get("ocffix.whole.Money"), money},
		"a union":           {part(1), map[string]any{"ocffix.whole.Money": money}},
		"a record":          {part(2), line},
		"an array":          {part(3), []any{line, map[string]any{"price": money, "next": map[string]any{"ocffix.whole.Line": line}}}},
		"a map":             {part(4), map[string]any{"a": "OK"}},
		"one that is complete": {order, map[string]any{
			"total": money, "paid": nil, "line": line, "lines": []any{}, "states": map[string]any{},
		}},
	} {
		for marshaler, marshal := range map[string]func(avro.Schema) ([]byte, error){
			"default": ocf.DefaultSchemaMarshaler, "full": ocf.FullSchemaMarshaler,
		} {
			t.Run(name+"/"+marshaler, func(t *testing.T) {
				var file bytes.Buffer
				enc, err := ocf.NewEncoderWithSchema(tc.schema, &file, ocf.WithSchemaMarshaler(marshal))
				require.NoError(t, err)
				require.NoError(t, enc.Encode(tc.value))
				require.NoError(t, enc.Close())

				// As another program reads it.
				dec, err := ocf.NewDecoder(&file, ocf.WithDecoderSchemaCache(&avro.SchemaCache{}))
				require.NoError(t, err)
				require.True(t, dec.HasNext())
				var got any
				require.NoError(t, dec.Decode(&got))
				assert.Equal(t, tc.value, got)
				assert.Equal(t, marshaler == "full", strings.Contains(string(dec.Metadata()["avro.schema"]), "Whether it is paid."), "the docs")
			})
		}
	}
}
