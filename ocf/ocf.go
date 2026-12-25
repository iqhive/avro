// Package ocf implements encoding and decoding of Avro Object Container Files as defined by the Avro specification.
//
// See the Avro specification for an understanding of Avro: http://avro.apache.org/docs/current/
package ocf

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/internal/schemax"
	"github.com/klauspost/compress/zstd"
)

const (
	schemaKey = "avro.schema"
	codecKey  = "avro.codec"
)

var (
	magicBytes = [4]byte{'O', 'b', 'j', 1}

	// HeaderSchema is the Avro schema of a container file header.
	HeaderSchema = avro.MustParse(`{
	"type": "record",
	"name": "org.apache.avro.file.Header",
	"fields": [
		{"name": "magic", "type": {"type": "fixed", "name": "Magic", "size": 4}},
		{"name": "meta", "type": {"type": "map", "values": "bytes"}},
		{"name": "sync", "type": {"type": "fixed", "name": "Sync", "size": 16}}
	]
}`)

	// DefaultSchemaMarshaler calls the schema's String() method, to produce
	// a "canonical" schema.
	DefaultSchemaMarshaler = defaultMarshalSchema
	// FullSchemaMarshaler calls the schema's MarshalJSON() method, to produce
	// a schema with all details preserved. The "canonical" schema returned by
	// the default marshaler does not preserve a type's extra properties.
	FullSchemaMarshaler = fullMarshalSchema
)

// Header represents an Avro container file header.
type Header struct {
	Magic [4]byte           `avro:"magic"`
	Meta  map[string][]byte `avro:"meta"`
	Sync  [16]byte          `avro:"sync"`
}

type decoderConfig struct {
	DecoderConfig avro.API
	// SchemaCache is nil for a cache of the decoder's own.
	SchemaCache               *avro.SchemaCache
	CodecOptions              codecOptions
	MaxBlockBytes             int
	MaxDecompressedBlockBytes int
}

// DecoderFunc represents a configuration function for Decoder.
type DecoderFunc func(cfg *decoderConfig)

// WithDecoderConfig sets the value decoder config on the OCF decoder.
func WithDecoderConfig(wCfg avro.API) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.DecoderConfig = wCfg
	}
}

// WithDecoderSchemaCache sets the schema cache for the decoder.
//
// If not specified, the decoder parses the file's schema in a cache of its own,
// so that the file neither replaces the types that the application has parsed
// nor uses them. Set avro.DefaultSchemaCache to share types with avro.Parse,
// for files that are trusted to define them. A file that NewDecoder refuses
// leaves nothing in the cache.
func WithDecoderSchemaCache(cache *avro.SchemaCache) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.SchemaCache = cache
	}
}

// WithZStandardDecoderOptions sets the options for the ZStandard decoder.
func WithZStandardDecoderOptions(opts ...zstd.DOption) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.CodecOptions.ZStandardOptions.DOptions = append(cfg.CodecOptions.ZStandardOptions.DOptions, opts...)
	}
}

// WithZStandardDecoder sets a pre-created ZStandard decoder to be reused.
// This allows sharing a single decoder across multiple OCF decoders for efficiency.
// The caller is responsible for closing the decoder after all OCF decoders are done.
func WithZStandardDecoder(dec *zstd.Decoder) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.CodecOptions.ZStandardOptions.Decoder = dec
	}
}

// WithMaxBlockBytes caps the declared compressed size of a single OCF data block; a header claiming more errors out before any allocation. Values <= 0 disable the check (the default).
//
// It does not bound decompression amplification — a small block can still expand much larger; combine it with WithMaxDecompressedBlockBytes.
func WithMaxBlockBytes(n int) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.MaxBlockBytes = n
	}
}

// WithMaxDecompressedBlockBytes caps the size of a single OCF data block after the codec decompresses it; built-in codecs (deflate, snappy, zstandard) reject inputs that would expand past it. Values <= 0 disable the check (the default).
//
// It does not apply to user-supplied codecs registered outside this package; with a zstandard decoder shared via WithZStandardDecoder it still rejects oversized output but cannot prevent the allocation, so set zstd.WithDecoderMaxMemory on the shared decoder to reject earlier.
func WithMaxDecompressedBlockBytes(n int) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.MaxDecompressedBlockBytes = n
	}
}

// Decoder reads and decodes Avro values from a container file.
type Decoder struct {
	reader *avro.Reader
	// block reads the values of the current block, from its decoded bytes.
	block  *avro.Reader
	meta   map[string][]byte
	sync   [16]byte
	schema avro.Schema

	codec Codec

	count         int64
	maxBlockBytes int
	// noBytes is whether the file's records take no bytes.
	noBytes bool
	// inBlock is whether block holds a block not yet checked for data left
	// after its last record.
	inBlock bool
}

// maxNoBytesRecords is the most records that take no bytes the encoder writes
// in a block: what a decoder allows such a block with the default Config.
const maxNoBytesRecords = 1024

// takesNoBytes reports whether every value of schema is encoded in no bytes: a
// null, a fixed of size 0, or a record whose fields all take no bytes. seen
// holds the answer for the records it has looked at; a record met again while
// its fields are looked at is recursive and counts as taking bytes.
func takesNoBytes(schema avro.Schema, seen map[*avro.RecordSchema]bool) bool {
	switch schema.Type() {
	case avro.Null:
		return true
	case avro.Fixed:
		return schema.(*avro.FixedSchema).Size() == 0
	case avro.Ref:
		return takesNoBytes(schema.(*avro.RefSchema).Schema(), seen)
	case avro.Record:
		rec := schema.(*avro.RecordSchema)
		if noBytes, ok := seen[rec]; ok {
			return noBytes
		}
		seen[rec] = false
		for _, f := range rec.Fields() {
			if !takesNoBytes(f.Type(), seen) {
				return false
			}
		}
		seen[rec] = true
		return true
	default:
		return false
	}
}

// NewDecoder returns a new decoder that reads from reader r.
func NewDecoder(r io.Reader, opts ...DecoderFunc) (*Decoder, error) {
	cfg := decoderConfig{
		DecoderConfig: avro.DefaultConfig,
		CodecOptions: codecOptions{
			DeflateCompressionLevel: flate.DefaultCompression,
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	cfg.CodecOptions.MaxDecompressedBytes = cfg.MaxDecompressedBlockBytes

	reader := avro.NewReader(r, 0, avro.WithReaderConfig(cfg.DecoderConfig))

	h, err := readHeader(reader, cfg.SchemaCache, cfg.CodecOptions, false)
	if err != nil {
		return nil, fmt.Errorf("decoder: %w", err)
	}

	return &Decoder{
		reader:        reader,
		block:         avro.NewReader(nil, 0, avro.WithReaderConfig(cfg.DecoderConfig)),
		meta:          h.Meta,
		sync:          h.Sync,
		codec:         h.Codec,
		schema:        h.Schema,
		maxBlockBytes: cfg.MaxBlockBytes,
		noBytes:       takesNoBytes(h.Schema, map[*avro.RecordSchema]bool{}),
	}, nil
}

// Metadata returns the header metadata.
func (d *Decoder) Metadata() map[string][]byte {
	return d.meta
}

// Schema returns the schema that was parsed from the file's metadata
// and that is used to interpret the file's contents.
func (d *Decoder) Schema() avro.Schema {
	return d.schema
}

// HasNext determines if there is another value to read.
func (d *Decoder) HasNext() bool {
	for d.count <= 0 && d.reader.Error == nil {
		d.count = d.readBlock()
	}

	if d.reader.Error != nil {
		return false
	}

	return d.count > 0
}

// Decode reads the next Avro encoded value from its input and stores it in the value pointed to by v.
func (d *Decoder) Decode(v any) error {
	if d.count <= 0 {
		return errors.New("decoder: no data found, call HasNext first")
	}

	d.count--

	d.block.ReadVal(d.schema, v)
	err := d.block.Error
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		// The block's count says a value is due, so a block that runs out
		// first is corrupt, not the end of the file: it ends iteration, and
		// Error reports it.
		err = fmt.Errorf("decoder: block holds fewer records than its count: %w", err)
		d.reader.Error = err
	}
	return err
}

// Error returns the last reader error.
func (d *Decoder) Error() error {
	if errors.Is(d.reader.Error, io.EOF) {
		return nil
	}

	return d.reader.Error
}

// Close releases codec resources.
func (d *Decoder) Close() error {
	if c, ok := d.codec.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// blockReadToEnd reports whether the block last read was read to its end, and
// records a corrupt block if data is left after its last record. The data
// holds exactly the block's records, and Java's reader refuses leftover bytes
// too ("Block read partially"): a count that is too low, or garbage after the
// records, would otherwise lose records without an error.
func (d *Decoder) blockReadToEnd() bool {
	if !d.inBlock {
		return true
	}
	d.inBlock = false
	if d.block.Error != nil {
		// Decode returned the error already.
		return true
	}
	if _ = d.block.Peek(); d.block.Error == nil {
		d.reader.Error = errors.New("decoder: block holds more data than its records")
		return false
	}
	return true
}

// takeNoBytesRecords counts a block's records, when they take no bytes, against
// the block reader's budget for such elements, which Config.MaxSliceAllocSize
// can lower. It reads the count as the header of an array of such elements, so
// a block gets what one value of such an array gets. Unbounded, a 120-byte
// file could claim 2^62 empty records.
func (d *Decoder) takeNoBytesRecords(count int64) bool {
	header := append(binary.AppendUvarint(nil, uint64(count)<<1), 0)
	d.block.Reset(header)
	d.block.ReadArrayCB(func(*avro.Reader) bool { return true })
	if err := d.block.Error; err != nil {
		d.reader.Error = fmt.Errorf("decoder: a block claims %d records that take no bytes: %w", count, err)
		return false
	}
	return true
}

func (d *Decoder) readBlock() int64 {
	if !d.blockReadToEnd() {
		return 0
	}

	// A reader error outside a block's data stays as it is, so that a
	// failed read is not taken for a corrupt file, and the end of the input
	// anywhere but before a block reads as io.ErrUnexpectedEOF.
	if _ = d.reader.Peek(); d.reader.Error != nil {
		// io.EOF: there is no next block.
		return 0
	}

	count := d.reader.ReadLong()
	if d.reader.Error != nil {
		return 0
	}
	if count < 0 {
		d.reader.ReportError("ocf decoder: read block", "negative record count")
		return 0
	}
	size64 := d.reader.ReadLong()
	if d.reader.Error != nil {
		return 0
	}
	if size64 < 0 {
		d.reader.ReportError("ocf decoder: read block", "block size is too small")
		return 0
	}
	if size64 > math.MaxInt {
		d.reader.ReportError("ocf decoder: read block", "block size is too big")
		return 0
	}
	if d.maxBlockBytes > 0 && size64 > int64(d.maxBlockBytes) {
		d.reader.ReportError("ocf decoder: read block", "block size is greater than `WithMaxBlockBytes`")
		return 0
	}
	if d.noBytes && !d.takeNoBytesRecords(count) {
		return 0
	}
	size := int(size64)

	data, err := readBounded(d.reader, size)
	if err != nil {
		d.reader.Error = err
		return 0
	}

	var sync [16]byte
	if d.reader.Read(sync[:]); d.reader.Error != nil {
		return 0
	}
	if d.sync != sync {
		d.reader.Error = errors.New("decoder: invalid block")
		return 0
	}

	// A block of no records is skipped without decompressing it, so a
	// compression bomb in one costs nothing; its data is not checked.
	if count > 0 {
		decoded, err := d.codec.Decode(data)
		if err != nil {
			d.reader.Error = err
			return 0
		}
		d.block.Reset(decoded)
		d.inBlock = true
	}

	return count
}

const blockReadChunkSize = 64 * 1024

func readBounded(r *avro.Reader, size int) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if size <= blockReadChunkSize {
		buf := make([]byte, size)
		r.Read(buf)
		if r.Error != nil {
			return nil, r.Error
		}
		return buf, nil
	}

	var out bytes.Buffer
	out.Grow(blockReadChunkSize)
	chunk := make([]byte, blockReadChunkSize)
	remaining := size
	for remaining > 0 {
		n := min(remaining, blockReadChunkSize)
		r.Read(chunk[:n])
		if r.Error != nil {
			return nil, r.Error
		}
		out.Write(chunk[:n])
		remaining -= n
	}
	return out.Bytes(), nil
}

type encoderConfig struct {
	BlockLength    int
	BlockSize      int
	CodecName      CodecName
	CodecOptions   codecOptions
	Metadata       map[string][]byte
	Sync           [16]byte
	EncodingConfig avro.API
	// SchemaCache is nil for the default of each schema that is parsed.
	SchemaCache     *avro.SchemaCache
	SchemaMarshaler func(avro.Schema) ([]byte, error)
}

// EncoderFunc represents a configuration function for Encoder.
type EncoderFunc func(cfg *encoderConfig)

// WithBlockLength sets the block length on the encoder.
func WithBlockLength(length int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.BlockLength = length
	}
}

// WithBlockSize sets the maximum uncompressed size of a buffered block before
// it is written and flushed to the underlying io.Writer (after compression).
func WithBlockSize(size int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.BlockSize = size
	}
}

// WithCodec sets the compression codec on the encoder.
func WithCodec(codec CodecName) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecName = codec
	}
}

// WithCompressionLevel sets the compression codec to deflate and
// the compression level on the encoder.
func WithCompressionLevel(compLvl int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecName = Deflate
		cfg.CodecOptions.DeflateCompressionLevel = compLvl
	}
}

// WithZStandardEncoderOptions sets the options for the ZStandard encoder.
func WithZStandardEncoderOptions(opts ...zstd.EOption) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecOptions.ZStandardOptions.EOptions = append(cfg.CodecOptions.ZStandardOptions.EOptions, opts...)
	}
}

// WithZStandardEncoder sets a pre-created ZStandard encoder to be reused.
// This allows sharing a single encoder across multiple OCF encoders for efficiency.
// The caller is responsible for closing the encoder after all OCF encoders are done.
func WithZStandardEncoder(enc *zstd.Encoder) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecOptions.ZStandardOptions.Encoder = enc
	}
}

// WithMetadata sets the metadata on the encoder header.
func WithMetadata(meta map[string][]byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Metadata = meta
	}
}

// WithMetadataKeyVal sets a single key-value pair for the metadata on
// the encoder header.
func WithMetadataKeyVal(key string, val []byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Metadata[key] = val
	}
}

// WithEncoderSchemaCache sets the schema cache for the encoder.
//
// If not specified, the schema given to NewEncoder is parsed in
// avro.DefaultSchemaCache, and that of an existing file to append to in a cache
// of its own, as WithDecoderSchemaCache describes.
func WithEncoderSchemaCache(cache *avro.SchemaCache) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.SchemaCache = cache
	}
}

// WithSchemaMarshaler sets the schema marshaler for the encoder.
// If not specified, defaults to DefaultSchemaMarshaler.
func WithSchemaMarshaler(m func(avro.Schema) ([]byte, error)) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.SchemaMarshaler = m
	}
}

// WithSyncBlock sets the sync block.
func WithSyncBlock(sync [16]byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Sync = sync
	}
}

// WithEncodingConfig sets the value encoder config on the OCF encoder.
func WithEncodingConfig(wCfg avro.API) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.EncodingConfig = wCfg
	}
}

// Encoder writes Avro container file to an output stream.
type Encoder struct {
	writer  *avro.Writer
	buf     *bytes.Buffer
	encoder *avro.Encoder
	sync    [16]byte

	codec Codec

	blockLength int
	count       int
	blockSize   int
	// noBytes is whether the records take no bytes: a block then holds at
	// most maxNoBytesRecords of them.
	noBytes bool

	// Stored for Reset.
	header Header
}

// NewEncoder returns a new encoder that writes to w using schema s.
//
// If the writer is an existing ocf file, it will append data using the
// existing schema.
func NewEncoder(s string, w io.Writer, opts ...EncoderFunc) (*Encoder, error) {
	cfg := computeEncoderConfig(opts)
	cache := cfg.SchemaCache
	if cache == nil {
		cache = avro.DefaultSchemaCache
	}
	schema, err := avro.ParseWithCache(s, "", cache)
	if err != nil {
		return nil, err
	}
	return newEncoder(schema, w, cfg)
}

// NewEncoderWithSchema returns a new encoder that writes to w using schema s.
//
// The file's header defines every type that the schema names, those too that
// the schema, taken from a cache or out of another schema, does not define
// itself.
//
// If the writer is an existing ocf file, it will append data using the
// existing schema.
func NewEncoderWithSchema(schema avro.Schema, w io.Writer, opts ...EncoderFunc) (*Encoder, error) {
	return newEncoder(schema, w, computeEncoderConfig(opts))
}

func newEncoder(schema avro.Schema, w io.Writer, cfg encoderConfig) (*Encoder, error) {
	switch file := w.(type) {
	case nil:
		return nil, errors.New("writer cannot be nil")
	case *os.File:
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}

		if info.Size() > 0 {
			reader := avro.NewReader(file, 0, avro.WithReaderConfig(cfg.EncodingConfig))
			h, err := readHeader(reader, cfg.SchemaCache, cfg.CodecOptions, true)
			if err != nil {
				return nil, err
			}

			writer := avro.NewWriter(w, 0, avro.WithWriterConfig(cfg.EncodingConfig))
			buf := &bytes.Buffer{}
			e := &Encoder{
				writer:      writer,
				buf:         buf,
				encoder:     cfg.EncodingConfig.NewEncoder(h.Schema, buf),
				sync:        h.Sync,
				codec:       h.Codec,
				blockLength: cfg.BlockLength,
				blockSize:   cfg.BlockSize,
				noBytes:     takesNoBytes(h.Schema, map[*avro.RecordSchema]bool{}),
				header: Header{
					Magic: magicBytes,
					Meta:  h.Meta,
					Sync:  h.Sync,
				},
			}
			return e, nil
		}
	}

	schema, err := schemax.Complete(schema, &avro.SchemaCache{})
	if err != nil {
		return nil, fmt.Errorf("the header has to define each type that the schema names, once: %w", err)
	}
	schemaJSON, err := cfg.SchemaMarshaler(schema)
	if err != nil {
		return nil, err
	}

	cfg.Metadata[schemaKey] = schemaJSON
	cfg.Metadata[codecKey] = []byte(cfg.CodecName)
	header := Header{
		Magic: magicBytes,
		Meta:  cfg.Metadata,
	}
	header.Sync = cfg.Sync
	if header.Sync == [16]byte{} {
		_, _ = rand.Read(header.Sync[:])
	}

	codec, err := resolveCodec(cfg.CodecName, cfg.CodecOptions)
	if err != nil {
		return nil, err
	}

	writer := avro.NewWriter(w, 0, avro.WithWriterConfig(cfg.EncodingConfig))
	if err = writeHeader(writer, header); err != nil {
		return nil, err
	}

	buf := &bytes.Buffer{}
	e := &Encoder{
		writer:      writer,
		buf:         buf,
		encoder:     cfg.EncodingConfig.NewEncoder(schema, buf),
		sync:        header.Sync,
		codec:       codec,
		blockLength: cfg.BlockLength,
		blockSize:   cfg.BlockSize,
		noBytes:     takesNoBytes(schema, map[*avro.RecordSchema]bool{}),
		header:      header,
	}
	return e, nil
}

func computeEncoderConfig(opts []EncoderFunc) encoderConfig {
	cfg := encoderConfig{
		BlockLength: 100,
		CodecName:   Null,
		CodecOptions: codecOptions{
			DeflateCompressionLevel: flate.DefaultCompression,
		},
		Metadata:        map[string][]byte{},
		EncodingConfig:  avro.DefaultConfig,
		SchemaMarshaler: DefaultSchemaMarshaler,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

func (e *Encoder) shouldWriteDataBlock() bool {
	blockLengthReached := e.blockLength != 0 && e.count >= e.blockLength
	blockSizeReached := e.blockSize != 0 && e.buf.Len() >= e.blockSize
	noBytesReached := e.noBytes && e.count >= maxNoBytesRecords
	return blockLengthReached || blockSizeReached || noBytesReached
}

// Write v to the internal buffer. This method skips the internal encoder and
// therefore the caller is responsible for encoding the bytes. No error will be
// thrown if the bytes does not conform to the schema given to NewEncoder, but
// the final ocf data will be corrupted.
func (e *Encoder) Write(p []byte) (n int, err error) {
	n, err = e.buf.Write(p)
	if err != nil {
		return n, err
	}

	e.count++
	if e.shouldWriteDataBlock() {
		if err = e.writerBlock(); err != nil {
			return n, err
		}
	}

	return n, e.writer.Error
}

// Encode writes the Avro encoding of v to the stream.
func (e *Encoder) Encode(v any) error {
	if err := e.encoder.Encode(v); err != nil {
		return err
	}

	e.count++
	if e.shouldWriteDataBlock() {
		if err := e.writerBlock(); err != nil {
			return err
		}
	}

	return e.writer.Error
}

// Flush flushes the underlying writer.
func (e *Encoder) Flush() error {
	if e.count == 0 {
		return nil
	}

	if err := e.writerBlock(); err != nil {
		return err
	}

	return e.writer.Error
}

// Close closes the encoder, flushing the writer and releasing codec resources.
func (e *Encoder) Close() error {
	err := e.Flush()
	if c, ok := e.codec.(io.Closer); ok {
		if cerr := c.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// Reset flushes any pending data, resets the encoder to write to a new io.Writer,
// and writes a fresh header with a new sync marker. The schema, codec, and other
// settings are preserved from the original encoder.
// This allows reusing the encoder for multiple files without reallocating buffers.
func (e *Encoder) Reset(w io.Writer) error {
	if err := e.Flush(); err != nil {
		return err
	}

	// Generate new sync marker for the new file.
	_, _ = rand.Read(e.header.Sync[:])
	e.sync = e.header.Sync

	// Reset writer to new output and write header.
	e.writer.Reset(w)
	if err := writeHeader(e.writer, e.header); err != nil {
		return err
	}

	// Reset buffer and encoder.
	e.buf.Reset()
	e.encoder.Reset(e.buf)
	e.count = 0

	return nil
}

func (e *Encoder) writerBlock() error {
	e.writer.WriteLong(int64(e.count))

	b := e.codec.Encode(e.buf.Bytes())

	e.writer.WriteLong(int64(len(b)))
	_, _ = e.writer.Write(b)

	_, _ = e.writer.Write(e.sync[:])

	e.count = 0
	e.buf.Reset()
	return e.writer.Flush()
}

type ocfHeader struct {
	Schema avro.Schema
	Codec  Codec
	Meta   map[string][]byte
	Sync   [16]byte
}

// writeHeader writes h a field at a time. As a struct it would depend on the
// config that writer has for the records: its tags on their TagKey, and the
// level it adds around its map on their MaxDepth.
func writeHeader(writer *avro.Writer, h Header) error {
	fields := HeaderSchema.(*avro.RecordSchema).Fields()
	writer.WriteVal(fields[0].Type(), h.Magic)
	writer.WriteVal(fields[1].Type(), h.Meta)
	writer.WriteVal(fields[2].Type(), h.Sync)
	return writer.Flush()
}

// readHeader reads the header of a file, and the file's blocks too when it is
// being appended to. It parses the schema last, so that a file refused for
// anything else puts none of its types in schemaCache, which is nil for a cache
// of the file's own.
func readHeader(
	reader *avro.Reader,
	schemaCache *avro.SchemaCache,
	codecOpts codecOptions,
	appending bool,
) (*ocfHeader, error) {
	// A field at a time, for the reason that writeHeader gives.
	var h Header
	fields := HeaderSchema.(*avro.RecordSchema).Fields()
	for i, field := range []struct {
		name  string
		value any
	}{{"Magic", &h.Magic}, {"Meta", &h.Meta}, {"Sync", &h.Sync}} {
		if reader.ReadVal(fields[i].Type(), field.value); reader.Error != nil {
			return nil, fmt.Errorf("unexpected error: %s: %w", field.name, reader.Error)
		}
	}

	if h.Magic != magicBytes {
		return nil, errors.New("invalid avro file")
	}

	codec, err := resolveCodec(CodecName(h.Meta[codecKey]), codecOpts)
	if err != nil {
		return nil, err
	}

	header := &ocfHeader{Codec: codec, Meta: h.Meta, Sync: h.Sync}
	if err := header.readSchema(reader, schemaCache, appending); err != nil {
		return nil, err
	}
	return header, nil
}

// readSchema does what is left of readHeader once h has the rest. It closes the
// codec of a file that it refuses.
func (h *ocfHeader) readSchema(reader *avro.Reader, cache *avro.SchemaCache, appending bool) (err error) {
	defer func() {
		if c, ok := h.Codec.(io.Closer); ok && err != nil {
			_ = c.Close()
		}
	}()

	option := "WithDecoderSchemaCache"
	if appending {
		option = "WithEncoderSchemaCache"
		if err := skipToEnd(reader, h.Sync); err != nil {
			return err
		}
	}
	if cache == nil {
		cache = &avro.SchemaCache{}
	}
	h.Schema, err = avro.ParseBytesWithCache(h.Meta[schemaKey], "", cache)
	if err != nil {
		return fmt.Errorf("%w (a type that the file names and does not define has to be in the cache of ocf.%s)", err, option)
	}
	return nil
}

func skipToEnd(reader *avro.Reader, sync [16]byte) error {
	for {
		// The file may end between blocks, and only there.
		if _ = reader.Peek(); errors.Is(reader.Error, io.EOF) {
			return nil
		}
		count := reader.ReadLong()
		if count < 0 {
			return errors.New("ocf decoder: negative record count")
		}
		size := reader.ReadLong()
		if size < 0 {
			return errors.New("ocf decoder: negative block size")
		}
		reader.SkipNBytesInt64(size)
		if reader.Error != nil {
			return reader.Error
		}

		var synMark [16]byte
		if reader.Read(synMark[:]); reader.Error != nil {
			return reader.Error
		}
		if sync != synMark {
			return errors.New("invalid block")
		}
	}
}

func defaultMarshalSchema(schema avro.Schema) ([]byte, error) {
	return []byte(schema.String()), nil
}

func fullMarshalSchema(schema avro.Schema) ([]byte, error) {
	return json.Marshal(schema)
}
