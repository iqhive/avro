package avro

import (
	"errors"
	"fmt"
	"io"
	"math"
	"unsafe"
)

const (
	maxIntBufSize  = 5
	maxLongBufSize = 10

	// lastIntByte and lastLongByte are the largest values the last byte of
	// an int or long varint can take: its bits past 32 or 64 would be lost,
	// so a byte above them is a malformed value, not a different valid one.
	lastIntByte  = 0x0f
	lastLongByte = 0x01
)

// ReaderFunc is a function used to customize the Reader.
type ReaderFunc func(r *Reader)

// WithReaderConfig specifies the configuration to use with a reader.
func WithReaderConfig(cfg API) ReaderFunc {
	return func(r *Reader) {
		r.cfg = cfg.(*frozenConfig)
	}
}

// Reader is an Avro specific io.Reader.
type Reader struct {
	cfg    *frozenConfig
	reader io.Reader
	slab   []byte
	buf    []byte
	head   int
	tail   int
	depth  int
	// offset is how many bytes of the input came before buf, so offset + head
	// is the position in the input.
	offset int64
	// valueStart is where the outermost value being read began. noBytesStart
	// is where the last one began that holds array elements or records that
	// take no bytes, noBytes how many it holds so far, and slackUsed how much
	// of the slack the values before that used since NewReader or Reset: see
	// takeNoBytes.
	valueStart   int64
	noBytesStart int64
	noBytes      int64
	slackUsed    int64
	Error        error
	// pending is an error the io.Reader returned together with data, which
	// the next loadMore reports: io.Reader does not promise to return it
	// again.
	pending error
}

// NewReader creates a new Reader.
func NewReader(r io.Reader, bufSize int, opts ...ReaderFunc) *Reader {
	reader := &Reader{
		cfg:    DefaultConfig.(*frozenConfig),
		reader: r,
	}
	for _, opt := range opts {
		opt(reader)
	}
	reader.buf = make([]byte, max(0, reader.cfg.getReadBufSize()))
	return reader
}

// Reset resets a Reader with a new byte array attached.
func (r *Reader) Reset(b []byte) *Reader {
	r.reader = nil
	r.buf = b
	r.head = 0
	r.tail = len(b)
	r.depth = 0
	r.offset = 0
	r.valueStart = 0
	r.noBytesStart = 0
	r.noBytes = 0
	r.slackUsed = 0
	r.pending = nil
	r.Error = nil
	return r
}

// enter counts one more level of nesting (a record, an array or a map) and
// reports whether it is within Config.MaxDepth. Past it, it records
// errMaxDepth and the level is not counted, so a caller that gets false must
// not call leave. The first level is the start of a value.
func (r *Reader) enter() bool {
	if r.depth >= r.cfg.getMaxDepth() {
		if r.Error == nil {
			r.Error = errMaxDepth
		}
		return false
	}
	if r.depth == 0 {
		r.valueStart = r.position()
	}
	r.depth++
	return true
}

// leave ends a level that enter counted.
func (r *Reader) leave() {
	r.depth--
}

// position returns how many bytes of the input have been read.
func (r *Reader) position() int64 {
	return r.offset + int64(r.head)
}

// noBytesPerByte is how many array elements, and records within records, that
// take no bytes each byte of a value pays for. This library writes arrays of
// such elements in blocks of at most maxNoBytesBlock, one byte of count each,
// so these stay within it unless the elements hold such records themselves.
const noBytesPerByte = 8

// takeNoBytes counts n more array elements that take no bytes of the input
// (nulls, empty records, fixeds of size 0), or records within a record that
// take none, and reports whether the Reader may read them. They cost no input,
// so unbounded, a block count or a schema alone would make the decoder
// allocate memory, and spend time, that the data does not fill. A value pays
// for noBytesPerByte of them with each of its own bytes. Past that it draws on
// a slack of minArrayGrowth (lowered, never raised, by
// Config.MaxSliceAllocSize) that the Reader's values share since
// NewReader or Reset: one value for Unmarshal, the whole stream for a Decoder,
// one block for the OCF decoder. So a value holds at most what its own bytes
// pay for plus the slack, whatever came before it, and a stream of tiny values
// cannot claim the slack again in each one. Past that it records an error.
//
// The bytes after such an element pay for it too, up to the next value that
// holds any. Otherwise a stream of records that each begin with an empty one
// would use the slack up.
func (r *Reader) takeNoBytes(n int) bool {
	if r.noBytesStart != r.valueStart {
		r.slackUsed += max(0, r.noBytes-noBytesPerByte*(r.valueStart-r.noBytesStart))
		r.noBytesStart, r.noBytes = r.valueStart, 0
	}
	paid := noBytesPerByte * (r.position() - r.valueStart)
	if int64(n) > paid-r.noBytes+r.cfg.getNoBytesSlack()-r.slackUsed {
		r.ReportError("decode", "more elements and records that take no bytes than the value pays for "+
			"(8 a byte, plus 1024 for the input)")
		return false
	}
	r.noBytes += int64(n)
	return true
}

// ReportError record an error in iterator instance with current position.
func (r *Reader) ReportError(operation, msg string) {
	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		return
	}

	r.Error = fmt.Errorf("avro: %s: %s", operation, msg)
}

func (r *Reader) loadMore() bool {
	if r.reader == nil {
		if r.Error == nil {
			r.head = r.tail
			r.Error = io.EOF
		}
		return false
	}

	if r.pending != nil {
		if r.Error == nil {
			r.Error = r.pending
		}
		return false
	}

	for {
		n, err := r.reader.Read(r.buf)
		if n == 0 {
			if err != nil {
				if r.Error == nil {
					r.Error = err
				}
				return false
			}
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			r.pending = err
		}

		r.offset += int64(r.head)
		r.head = 0
		r.tail = n
		return true
	}
}

// cutShort turns the end of the input, met inside a value, into
// io.ErrUnexpectedEOF: io.EOF means the input ended between values.
func cutShort(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (r *Reader) readByte() byte {
	if r.head != r.tail {
		r.head++
		return r.buf[r.head-1]
	}

	return r.readByteSlow()
}

//go:noinline
func (r *Reader) readByteSlow() byte {
	if !r.loadMore() {
		r.Error = cutShort(r.Error)
		return 0
	}

	b := r.buf[r.head]
	r.head++

	return b
}

// Peek returns the next byte in the buffer.
// The Reader Error will be io.EOF if no next byte exists.
func (r *Reader) Peek() byte {
	if r.head == r.tail {
		if !r.loadMore() {
			return 0
		}
	}
	return r.buf[r.head]
}

// Read reads data into the given bytes.
func (r *Reader) Read(b []byte) {
	size := len(b)
	read := 0

	for read < size {
		if r.head == r.tail {
			if !r.loadMore() {
				r.Error = cutShort(r.Error)
				return
			}
		}

		n := copy(b[read:], r.buf[r.head:r.tail])
		r.head += n
		read += n
	}
}

// ReadBool reads a Bool from the Reader.
func (r *Reader) ReadBool() bool {
	b := r.readByte()

	if b != 0 && b != 1 {
		r.ReportError("ReadBool", "invalid bool")
	}
	return b == 1
}

// ReadInt reads an Int from the Reader.
//
//nolint:dupl
func (r *Reader) ReadInt() int32 {
	if r.Error != nil {
		return 0
	}

	// Fast path: enough bytes in buffer for maximum varint size.
	if r.tail-r.head >= maxIntBufSize {
		var v uint32
		var s uint8
		for i, b := range r.buf[r.head : r.head+maxIntBufSize] {
			v |= uint32(b&0x7f) << s
			if b&0x80 == 0 {
				if i == maxIntBufSize-1 && b > lastIntByte {
					break
				}
				r.head += i + 1
				return int32((v >> 1) ^ -(v & 1))
			}
			s += 7
		}
		r.ReportError("ReadInt", "int overflow")
		return 0
	}

	// Slow path: not enough bytes in buffer, may need to load more.
	var (
		n int
		v uint32
		s uint8
	)

	for {
		tail := r.tail
		if r.tail-r.head+n > maxIntBufSize {
			tail = r.head + maxIntBufSize - n
		}

		// Consume what it is in the buffer.
		var i int
		for _, b := range r.buf[r.head:tail] {
			v |= uint32(b&0x7f) << s
			if b&0x80 == 0 {
				if n+i == maxIntBufSize-1 && b > lastIntByte {
					r.ReportError("ReadInt", "int overflow")
					return 0
				}
				r.head += i + 1
				return int32((v >> 1) ^ -(v & 1))
			}
			s += 7
			i++
		}
		if n >= maxIntBufSize {
			r.ReportError("ReadInt", "int overflow")
			return 0
		}
		r.head += i
		n += i

		// We ran out of buffer and are not at the end of the int,
		// Read more into the buffer.
		if !r.loadMore() {
			r.Error = fmt.Errorf("reading int: %w", cutShort(r.Error))
			return 0
		}
	}
}

// ReadLong reads a Long from the Reader.
//
//nolint:dupl
func (r *Reader) ReadLong() int64 {
	if r.Error != nil {
		return 0
	}

	// Fast path: enough bytes in buffer for maximum varint size.
	if r.tail-r.head >= maxLongBufSize {
		var v uint64
		var s uint8
		for i, b := range r.buf[r.head : r.head+maxLongBufSize] {
			v |= uint64(b&0x7f) << s
			if b&0x80 == 0 {
				if i == maxLongBufSize-1 && b > lastLongByte {
					break
				}
				r.head += i + 1
				return int64((v >> 1) ^ -(v & 1))
			}
			s += 7
		}
		r.ReportError("ReadLong", "int overflow")
		return 0
	}

	// Slow path: not enough bytes in buffer, may need to load more.
	var (
		n int
		v uint64
		s uint8
	)

	for {
		tail := r.tail
		if r.tail-r.head+n > maxLongBufSize {
			tail = r.head + maxLongBufSize - n
		}

		// Consume what it is in the buffer.
		var i int
		for _, b := range r.buf[r.head:tail] {
			v |= uint64(b&0x7f) << s
			if b&0x80 == 0 {
				if n+i == maxLongBufSize-1 && b > lastLongByte {
					r.ReportError("ReadLong", "int overflow")
					return 0
				}
				r.head += i + 1
				return int64((v >> 1) ^ -(v & 1))
			}
			s += 7
			i++
		}
		if n >= maxLongBufSize {
			r.ReportError("ReadLong", "int overflow")
			return 0
		}
		r.head += i
		n += i

		// We ran out of buffer and are not at the end of the long,
		// Read more into the buffer.
		if !r.loadMore() {
			r.Error = fmt.Errorf("reading long: %w", cutShort(r.Error))
			return 0
		}
	}
}

// ReadBytes reads Bytes from the Reader.
func (r *Reader) ReadBytes() []byte {
	return r.readBytes("ReadBytes", "bytes")
}

// ReadString reads a String from the Reader.
func (r *Reader) ReadString() string {
	b := r.readBytes("ReadString", "string")
	if len(b) == 0 {
		return ""
	}

	return *(*string)(unsafe.Pointer(&b))
}

func (r *Reader) readBytes(fnName, op string) []byte {
	size64 := r.ReadLong()
	if size64 < 0 {
		r.ReportError(fnName, "invalid "+op+" length")
		return nil
	}
	if size64 == 0 {
		return []byte{}
	}
	if maxSize := r.cfg.getMaxByteSliceSize(); maxSize > 0 && size64 > int64(maxSize) {
		r.ReportError(fnName, "size is greater than `Config.MaxByteSliceSize`")
		return nil
	}
	// MaxByteSliceSize defaults to MaxInt, so the cap above usually catches
	// oversize lengths. The standalone check defends configurations that
	// disable the cap or set it above the platform int range.
	if size64 > math.MaxInt {
		r.ReportError(fnName, op+" length is too big")
		return nil
	}

	size := int(size64)

	// The bytes are entirely in the buffer and of a reasonable size.
	// Use the byte slab.
	if r.head+size <= r.tail && size <= r.cfg.getSlabSize() {
		if cap(r.slab) < size {
			r.slab = make([]byte, r.cfg.getSlabSize())
		}

		_ = r.slab[size-1] // Bounds check hint to compiler.

		// The slice is capped at its own length: with the rest of the slab as
		// spare capacity, appending to it would overwrite the values read after
		// it, strings among them.
		dst := r.slab[:size:size]
		r.slab = r.slab[size:]
		copy(dst, r.buf[r.head:r.head+size])
		r.head += size
		return dst
	}

	buf := make([]byte, size)
	r.Read(buf)
	return buf
}

// ReadBlockHeader reads a Block Header from the Reader.
func (r *Reader) ReadBlockHeader() (int, int) {
	length64 := r.ReadLong()
	if length64 > math.MaxInt {
		r.ReportError("read block header", "block length is too big")
		return 0, 0
	}
	// check for too small value on 32-bit architecture and for math.MinInt on both 32- and 64-bit which cannot be negated
	if length64 <= math.MinInt {
		r.ReportError("read block header", "block length is too small")
		return 0, 0
	}

	length := int(length64)
	if length >= 0 {
		return length, 0
	}

	size64 := r.ReadLong()
	if size64 > math.MaxInt {
		r.ReportError("read block header", "skip size is too big")
		return 0, 0
	}
	if size64 < 0 {
		r.ReportError("read block header", "skip size is too small")
		return 0, 0
	}
	size := int(size64)

	return -length, size
}
