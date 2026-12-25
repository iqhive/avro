package avro

import (
	"bytes"
	"encoding/json"
	"strings"
)

// canonicalText returns the canonical form of schema. It writes into one
// buffer: a schema that took over the text of the ones inside it would copy
// that of a deeply nested type once for each level around it.
func canonicalText(schema Schema) string {
	var buf strings.Builder
	writeCanonicalText(&buf, schema)
	return buf.String()
}

func writeCanonicalText(buf *strings.Builder, schema Schema) {
	switch s := schema.(type) {
	case *RecordSchema:
		typ := "record"
		if s.isError {
			typ = "error"
		}
		buf.WriteString(`{"name":"` + s.FullName() + `","type":"` + typ + `","fields":[`)
		for i, field := range s.fields {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeCanonicalField(buf, field)
		}
		buf.WriteString(`]}`)
	case *ArraySchema:
		buf.WriteString(`{"type":"array","items":`)
		writeCanonicalText(buf, s.items)
		buf.WriteByte('}')
	case *MapSchema:
		buf.WriteString(`{"type":"map","values":`)
		writeCanonicalText(buf, s.values)
		buf.WriteByte('}')
	case *UnionSchema:
		buf.WriteByte('[')
		for i, typ := range s.types {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeCanonicalText(buf, typ)
		}
		buf.WriteByte(']')
	default:
		buf.WriteString(schema.String())
	}
}

func writeCanonicalField(buf *strings.Builder, field *Field) {
	buf.WriteString(`{"name":"` + field.name + `","type":`)
	writeCanonicalText(buf, field.typ)
	buf.WriteByte('}')
}

// jsonWriter is a schema that holds others, or a field. It writes its JSON and
// theirs into one buffer, as canonicalText does and for the same reason.
type jsonWriter interface {
	writeJSON(buf *bytes.Buffer) error
}

// marshalJSON returns the JSON of v, with the escapes of json.Marshal.
func marshalJSON(v jsonWriter) ([]byte, error) {
	buf := new(bytes.Buffer)
	if err := v.writeJSON(buf); err != nil {
		return nil, err
	}
	return json.Marshal(json.RawMessage(buf.Bytes()))
}

func writeSchemaJSON(buf *bytes.Buffer, schema Schema) error {
	if w, ok := schema.(jsonWriter); ok {
		return w.writeJSON(buf)
	}
	text, err := json.Marshal(schema)
	if err != nil {
		return err
	}
	buf.Write(text)
	return nil
}
