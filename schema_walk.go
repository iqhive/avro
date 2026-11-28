package avro

import (
	"fmt"
	"slices"
)

// dereferencer walks a newly parsed schema for derefSchema.
type dereferencer struct {
	// seen holds the named types met so far, each as the schema met first
	// under its name.
	seen map[string]NamedSchema
	// earlier holds the schemas the parse took from the cache that belong
	// to earlier parses. Everything they reach belongs to earlier parses
	// too.
	earlier map[Schema]struct{}
	// alike holds the named schemas found to define the same type as the one
	// met first under their name, so each is compared once.
	alike map[NamedSchema]struct{}
	// err is set by the first name met with two definitions.
	err error
}

// walk returns what schema becomes, and whether that is another schema than
// schema itself. shared means schema belongs to an earlier parse.
func (d *dereferencer) walk(schema Schema, shared bool) (Schema, bool) {
	if d.err != nil {
		return schema, false
	}
	switch s := schema.(type) {
	case *RefSchema:
		if d.saw(s.Schema()) {
			return s, false
		}
		def, _ := d.children(s.Schema(), shared || d.isEarlier(s))
		return def, true
	case NamedSchema:
		if d.saw(s) {
			return NewRefSchema(s), true
		}
		return d.children(s, shared || d.isEarlier(s))
	default:
		return d.children(schema, shared || d.isEarlier(schema))
	}
}

// saw reports whether a type of named's name was met before, and records named
// as met if not. One schema can meet a name twice as two schemas: its own
// definition and one inside a type from the cache, or two from the cache that
// earlier parses made. Its String keeps only the first, so a second one that
// defines the type differently fails the parse.
func (d *dereferencer) saw(named NamedSchema) bool {
	first, ok := d.seen[named.FullName()]
	if !ok {
		d.seen[named.FullName()] = named
		return false
	}
	if !d.alikeTo(first, named) {
		d.err = fmt.Errorf("avro: duplicate name %q with a different definition", named.FullName())
	}
	return true
}

// alikeTo reports whether named defines the same type as first, the schema met
// first under its name.
func (d *dereferencer) alikeTo(first, named NamedSchema) bool {
	if !ownNamed(named) {
		return sameDefinition(first, named, map[string]struct{}{})
	}
	if _, ok := d.alike[named]; ok || first == named {
		return true
	}
	if !sameDefinition(first, named, map[string]struct{}{}) {
		return false
	}
	d.alike[named] = struct{}{}
	return true
}

// ownNamed reports whether named is one of the package's own named types.
// Only those are compared or used as map keys: a NamedSchema implemented
// outside the package need not be comparable.
func ownNamed(named NamedSchema) bool {
	switch named.(type) {
	case *RecordSchema, *EnumSchema, *FixedSchema:
		return true
	default:
		return false
	}
}

// sameDefinition reports whether a and b define the same type, as String
// writes it, whether each holds a named type as its definition or as a
// reference to it. met holds the record names being compared, so that a
// recursive record compares in finite time.
func sameDefinition(a, b Schema, met map[string]struct{}) bool {
	if ref, ok := a.(*RefSchema); ok {
		a = ref.Schema()
	}
	if ref, ok := b.(*RefSchema); ok {
		b = ref.Schema()
	}
	switch a := a.(type) {
	case *RecordSchema:
		b, ok := b.(*RecordSchema)
		if !ok || a.FullName() != b.FullName() || a.isError != b.isError || len(a.fields) != len(b.fields) {
			return false
		}
		if _, ok := met[a.FullName()]; ok || a == b {
			return true
		}
		met[a.FullName()] = struct{}{}
		for i, f := range a.fields {
			if f.name != b.fields[i].name || !sameDefinition(f.typ, b.fields[i].typ, met) {
				return false
			}
		}
		return true
	case *ArraySchema:
		b, ok := b.(*ArraySchema)
		return ok && sameDefinition(a.items, b.items, met)
	case *MapSchema:
		b, ok := b.(*MapSchema)
		return ok && sameDefinition(a.values, b.values, met)
	case *UnionSchema:
		b, ok := b.(*UnionSchema)
		if !ok || len(a.types) != len(b.types) {
			return false
		}
		for i, t := range a.types {
			if !sameDefinition(t, b.types[i], met) {
				return false
			}
		}
		return true
	default:
		// An enum, a fixed, a primitive or null: String is all of it.
		return a.String() == b.String()
	}
}

func (d *dereferencer) isEarlier(schema Schema) bool {
	if !hasChildren(schema) {
		return false
	}
	_, ok := d.earlier[schema]
	return ok
}

// children walks schema's children. It writes a changed child into schema
// when schema is the parse's own, and otherwise returns a copy of schema that
// holds the change.
func (d *dereferencer) children(schema Schema, shared bool) (Schema, bool) {
	switch s := schema.(type) {
	case *RecordSchema:
		var fields []*Field
		for i, f := range s.fields {
			typ, changed := d.walk(f.typ, shared)
			switch {
			case !changed:
			case !shared:
				f.typ = typ
			default:
				if fields == nil {
					fields = slices.Clone(s.fields)
				}
				fields[i] = f.withType(typ)
			}
		}
		if fields == nil {
			return s, false
		}
		return s.withFields(fields), true
	case *ArraySchema:
		items, changed := d.walk(s.items, shared)
		if !changed {
			return s, false
		}
		if !shared {
			s.items = items
			return s, false
		}
		return &ArraySchema{
			properties:         s.properties,
			cacheFingerprinter: cacheFingerprinter{writerFingerprint: s.writerFingerprint},
			items:              items,
		}, true
	case *MapSchema:
		values, changed := d.walk(s.values, shared)
		if !changed {
			return s, false
		}
		if !shared {
			s.values = values
			return s, false
		}
		return &MapSchema{
			properties:         s.properties,
			cacheFingerprinter: cacheFingerprinter{writerFingerprint: s.writerFingerprint},
			values:             values,
		}, true
	case *UnionSchema:
		var types Schemas
		for i, t := range s.types {
			typ, changed := d.walk(t, shared)
			switch {
			case !changed:
			case !shared:
				s.types[i] = typ
			default:
				if types == nil {
					types = slices.Clone(s.types)
				}
				types[i] = typ
			}
		}
		if types == nil {
			return s, false
		}
		return &UnionSchema{
			cacheFingerprinter: cacheFingerprinter{writerFingerprint: s.writerFingerprint},
			types:              types,
		}, true
	default:
		return schema, false
	}
}

// withFields returns a copy of s with fields in place of its own.
func (s *RecordSchema) withFields(fields []*Field) *RecordSchema {
	return &RecordSchema{
		name:               s.name,
		properties:         s.properties,
		cacheFingerprinter: cacheFingerprinter{writerFingerprint: s.writerFingerprint},
		isError:            s.isError,
		fields:             fields,
		doc:                s.doc,
	}
}

// withType returns a copy of f with typ in place of its own type, which typ
// stands for: the type itself or a reference to it.
func (f *Field) withType(typ Schema) *Field {
	return &Field{
		properties: f.properties,
		name:       f.name,
		aliases:    f.aliases,
		doc:        f.doc,
		typ:        typ,
		hasDef:     f.hasDef,
		def:        f.def,
		order:      f.order,
		action:     f.action,
	}
}

// hasChildren reports whether schema holds or refers to other schemas, which
// derefSchema may have to change. Only these are ever map keys: a Schema
// implemented outside the package need not be comparable.
func hasChildren(schema Schema) bool {
	switch schema.(type) {
	case *RefSchema, *RecordSchema, *ArraySchema, *MapSchema, *UnionSchema:
		return true
	default:
		return false
	}
}

// schemaChildren returns the direct child schemas without modifying the schema.
func schemaChildren(schema Schema) []Schema {
	switch s := schema.(type) {
	case *RecordSchema:
		children := make([]Schema, 0, len(s.Fields()))
		for _, f := range s.Fields() {
			children = append(children, f.Type())
		}
		return children
	case *ArraySchema:
		return []Schema{s.Items()}
	case *MapSchema:
		return []Schema{s.Values()}
	case *UnionSchema:
		return s.Types()
	default:
		return nil
	}
}
