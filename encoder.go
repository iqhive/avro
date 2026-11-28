package avro

import (
	"io"
)

// Encoder writes Avro values to an output stream.
type Encoder struct {
	s Schema
	w *Writer
}

// NewEncoder returns a new encoder that writes to w using schema s.
func NewEncoder(s string, w io.Writer) (*Encoder, error) {
	sch, err := Parse(s)
	if err != nil {
		return nil, err
	}
	return NewEncoderForSchema(sch, w), nil
}

// NewEncoderForSchema returns a new encoder that writes to w using schema.
func NewEncoderForSchema(schema Schema, w io.Writer) *Encoder {
	return DefaultConfig.NewEncoder(schema, w)
}

// Encode writes the Avro encoding of v to the stream. A value that fails to
// encode writes nothing and leaves the Encoder ready for the next one; an
// error writing to the stream ends it.
func (e *Encoder) Encode(v any) error {
	if e.w.Error != nil {
		return e.w.Error
	}
	start := len(e.w.buf)
	e.w.WriteVal(e.s, v)
	if err := e.w.Error; err != nil {
		e.w.buf = e.w.buf[:start]
		e.w.Error = nil
		return err
	}
	_ = e.w.Flush()
	return e.w.Error
}

// Reset resets the encoder to write to a new io.Writer.
func (e *Encoder) Reset(w io.Writer) {
	e.w.Reset(w)
}

// Marshal returns the Avro encoding of v.
func Marshal(schema Schema, v any) ([]byte, error) {
	return DefaultConfig.Marshal(schema, v)
}
