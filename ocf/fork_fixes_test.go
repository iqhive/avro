package ocf_test

// Regression tests for defects found in the ocf package after the fork from
// hamba/avro and iskorotkov/avro. Each test says what went wrong.

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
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

// ocf.NewDecoder parses a file's header schema into avro.DefaultSchemaCache,
// so a file from anyone could name the application's types without defining
// them, and parsing it rewrote the application's schemas: its String no
// longer defined the types it names, and the writes raced with the
// application's own use of them.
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
	_, err = ocf.NewDecoder(bytes.NewReader(file))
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
