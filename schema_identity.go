package avro

import (
	"crypto/sha256"
	"fmt"
)

// codecIdentity returns what a Config finds the codecs of schema by, a hash of
// all that codecs read of it. So two schemas share codecs only if these serve
// both. Where the canonical form tells all of it, that is schema's Fingerprint.
//
// The canonical form leaves out field defaults, field aliases and enum
// defaults. Encoders write a default for a field the Go value does not have,
// the struct decoder finds a Go field by a schema field's aliases, and a
// resolved enum reads a symbol the reader lacks as its default.
//
// It leaves out what resolving against a writer's schema adds, which is how
// the data was written: the type of a promoted primitive, the symbols of an
// enum, and which fields the decoder skips or fills with their default.
//
// And it cannot tell which type a name stands for if the schema does not
// define that type but only refers to it, or holds two versions of it.
//
// A type converter is given the schema of its value, so it can read the rest:
// docs, properties, the aliases of types and the sort order of fields. Nothing
// else reads them, so only the identity for a Config with converters tells them.
func codecIdentity(schema Schema, converters bool) [32]byte {
	w := identityWalk{
		places:     map[any]int{},
		names:      map[string]struct{}{},
		converters: converters,
		hidden:     converters,
	}
	w.walk(schema)
	if !w.hidden {
		return schema.Fingerprint()
	}
	return sha256.Sum256(w.text)
}

// identityWalk writes what codecs read of a schema, from its root down.
type identityWalk struct {
	text []byte
	// places numbers the named types, and the fields that resolved records
	// share, as they are met. Each is written once and told by its number from
	// then on. A name would not do: one schema can hold two versions of a type.
	places map[any]int
	// names holds the full names of the types met.
	names map[string]struct{}
	// converters is whether type converters can read the schema.
	converters bool
	// hidden is whether text tells something that the canonical form does not,
	// or tells twice.
	hidden bool
}

func (w *identityWalk) walk(schema Schema) {
	ref, isRef := schema.(*RefSchema)
	if isRef {
		schema = ref.Schema()
		// A type converter applies to a type that a schema holds itself, and
		// not to a reference to one.
		w.printf("ref;")
	}
	switch s := schema.(type) {
	case *RecordSchema:
		if w.metType(s, isRef) {
			return
		}
		w.printf("record %q %t %d;", s.FullName(), s.isError, len(s.fields))
		w.rest(s.props, s.doc, s.aliases...)
		for _, f := range s.fields {
			w.field(f)
		}
	case *EnumSchema:
		if w.metType(s, isRef) {
			return
		}
		w.hidden = w.hidden || s.def != "" || len(s.encodedSymbols) > 0
		w.printf("enum %q %q %q %q;", s.FullName(), s.symbols, s.def, s.encodedSymbols)
		w.rest(s.props, s.doc, s.aliases...)
	case *FixedSchema:
		if w.metType(s, isRef) {
			return
		}
		w.printf("%q;", s)
		w.rest(s.props, "", s.aliases...)
	case *PrimitiveSchema:
		w.hidden = w.hidden || s.encodedType != ""
		w.printf("%q %q;", s, s.encodedType)
		w.rest(s.props, "")
	case *NullSchema:
		w.printf("%q;", s)
		w.rest(s.props, "")
	case *ArraySchema:
		w.printf("array;")
		w.rest(s.props, "")
		w.walk(s.items)
	case *MapSchema:
		w.printf("map;")
		w.rest(s.props, "")
		w.walk(s.values)
	case *UnionSchema:
		w.printf("union %d;", len(s.types))
		for _, typ := range s.types {
			w.walk(typ)
		}
	default:
		w.printf("%q;", schema)
	}
}

func (w *identityWalk) field(f *Field) {
	if f.action == FieldSetDefault && w.met(f) {
		return
	}
	w.hidden = w.hidden || f.action != "" || len(f.aliases) > 0 || f.hasDef
	w.printf("field %q %q %q;", f.name, f.action, f.aliases)
	if f.hasDef {
		w.printf("default %#v;", f.def)
	}
	w.rest(f.props, f.doc, string(f.order))
	w.walk(f.typ)
}

// rest writes what only type converters read of a part of the schema: its
// properties, its doc, and the aliases of a type or the order of a field.
func (w *identityWalk) rest(props map[string]any, doc string, more ...string) {
	if w.converters {
		w.printf("rest %#v %q %q;", props, doc, more)
	}
}

// metType reports whether it has met named before.
func (w *identityWalk) metType(named NamedSchema, byRef bool) bool {
	if w.met(named) {
		// The canonical form writes a type in full wherever the schema holds it
		// itself. For records that each hold the next one twice, it would
		// never end.
		w.hidden = w.hidden || !byRef
		return true
	}
	// The canonical form tells what a name in it stands for if it has defined
	// that name, and once, and the name is not that of a primitive type.
	name := named.FullName()
	_, twice := w.names[name]
	w.names[name] = struct{}{}
	w.hidden = w.hidden || byRef || twice || isNative(Type(name))
	return false
}

// met reports whether it has met part before, and then writes its number.
func (w *identityWalk) met(part any) bool {
	if place, ok := w.places[part]; ok {
		w.printf("again %d;", place)
		return true
	}
	w.places[part] = len(w.places)
	return false
}

func (w *identityWalk) printf(format string, args ...any) {
	w.text = fmt.Appendf(w.text, format, args...)
}
