package avro

import (
	"fmt"
	"slices"
)

// compatKey is a pair of named schemas that one operation has compared. It
// holds the schemas and not their fingerprints: a schema can hold two versions
// of a type that differ only in what a fingerprint leaves out, such as a
// default or an alias, and that decides which writers each can read.
type compatKey struct {
	reader NamedSchema
	writer NamedSchema
}

// SchemaCompatibility determines the compatibility of schemas.
type SchemaCompatibility struct{}

// comparison is whether a type of the writer can be read as one of the reader.
// A type that holds itself needs the answer that it is part of. So each
// comparison is taken to succeed until it is found to fail, and then fails
// those that need it.
type comparison struct {
	err error
	// users are the comparisons that need this one.
	users []*comparison
	// next is set if the reader has a union for the writer's type. It compares
	// the next type of it that may do, or fails the comparison if none is left.
	next func()
}

// compatibilityOperation holds state that must not cross top-level operations.
type compatibilityOperation struct {
	SchemaCompatibility
	cache map[compatKey]*comparison
	// todo is what is left to do. It waits here, as schemas can lead from one
	// pair of types to the next through all of them, too many for the stack.
	todo []func()
}

// NewSchemaCompatibility creates a new schema compatibility instance.
func NewSchemaCompatibility() *SchemaCompatibility {
	return &SchemaCompatibility{}
}

// Compatible determines the compatibility if the reader and writer schemas.
func (c *SchemaCompatibility) Compatible(reader, writer Schema) error {
	op := compatibilityOperation{cache: make(map[compatKey]*comparison)}
	return op.compatible(reader, writer)
}

func (c *compatibilityOperation) compatible(reader, writer Schema) error {
	answer := &comparison{}
	c.compare(reader, writer, answer)
	for len(c.todo) > 0 && answer.err == nil {
		do := c.todo[0]
		c.todo = c.todo[1:]
		do()
	}
	return answer.err
}

// fail fails answer, and then those that need it.
func (c *compatibilityOperation) fail(answer *comparison, err error) {
	if answer.err != nil {
		return
	}

	answer.err = err
	for _, user := range answer.users {
		if user.next != nil {
			c.todo = append(c.todo, user.next)
			continue
		}
		c.todo = append(c.todo, func() { c.fail(user, err) })
	}
}

// compare compares reader with writer for user, which needs them to fit.
func (c *compatibilityOperation) compare(reader, writer Schema, user *comparison) {
	if user.err != nil {
		return
	}

	// If the schema is a reference, get the actual schema
	if reader.Type() == Ref {
		reader = reader.(*RefSchema).Schema()
	}
	if writer.Type() == Ref {
		writer = writer.(*RefSchema).Schema()
	}

	// Only a named schema can be met again, through a reference to it.
	r, _ := reader.(NamedSchema)
	w, _ := writer.(NamedSchema)
	if !ownNamed(r) || !ownNamed(w) {
		if err := c.match(reader, writer, user); err != nil {
			c.fail(user, err)
		}
		return
	}

	key := compatKey{reader: r, writer: w}
	pair, ok := c.cache[key]
	if !ok {
		pair = &comparison{}
		c.cache[key] = pair
		c.todo = append(c.todo, func() {
			if err := c.match(reader, writer, pair); err != nil {
				c.fail(pair, err)
			}
		})
	}
	if pair.err != nil {
		c.fail(user, pair.err)
		return
	}
	pair.users = append(pair.users, user)
}

// match returns why reader and writer do not fit, if they show it themselves.
// It compares the types that they hold for user.
func (c *compatibilityOperation) match(reader, writer Schema, user *comparison) error {
	if reader.Type() != writer.Type() {
		if writer.Type() == Union {
			// Reader must be compatible with all types in writer
			for _, schema := range writer.(*UnionSchema).Types() {
				c.compare(reader, schema, user)
			}

			return nil
		}

		if reader.Type() == Union {
			// Writer must be compatible with at least one reader schema
			types := c.candidates(reader.(*UnionSchema), writer)
			choice := &comparison{users: []*comparison{user}}
			choice.next = func() {
				if user.err != nil {
					return
				}
				if len(types) == 0 {
					choice.next = nil
					c.fail(choice, fmt.Errorf("reader union lacking writer schema %s", writer.Type()))
					return
				}
				// Most often the first one does. The others can be many, and to
				// compare them takes time in proportion to all that they hold.
				schema := types[0]
				types = types[1:]
				c.compare(schema, writer, &comparison{users: []*comparison{choice}})
			}
			choice.next()

			return nil
		}

		switch writer.Type() {
		case Int:
			if reader.Type() == Long || reader.Type() == Float || reader.Type() == Double {
				return nil
			}

		case Long:
			if reader.Type() == Float || reader.Type() == Double {
				return nil
			}

		case Float:
			if reader.Type() == Double {
				return nil
			}

		case String:
			if reader.Type() == Bytes {
				return nil
			}

		case Bytes:
			if reader.Type() == String {
				return nil
			}
		}

		return fmt.Errorf("reader schema %s not compatible with writer schema %s", reader.Type(), writer.Type())
	}

	switch reader.Type() {
	case Array:
		c.compare(reader.(*ArraySchema).Items(), writer.(*ArraySchema).Items(), user)

	case Map:
		c.compare(reader.(*MapSchema).Values(), writer.(*MapSchema).Values(), user)

	case Fixed:
		r := reader.(*FixedSchema)
		w := writer.(*FixedSchema)

		if err := c.checkSchemaName(r, w); err != nil {
			return err
		}

		if err := c.checkFixedSize(r, w); err != nil {
			return err
		}

	case Enum:
		r := reader.(*EnumSchema)
		w := writer.(*EnumSchema)

		if err := c.checkSchemaName(r, w); err != nil {
			return err
		}

		if err := c.checkEnumSymbols(r, w); err != nil {
			if r.HasDefault() {
				return nil
			}
			return err
		}

	case Record:
		r := reader.(*RecordSchema)
		w := writer.(*RecordSchema)

		if err := c.checkSchemaName(r, w); err != nil {
			return err
		}

		if err := c.checkRecordFields(r, w, user); err != nil {
			return err
		}

	case Union:
		for _, schema := range writer.(*UnionSchema).Types() {
			c.compare(reader, schema, user)
		}
	}

	return nil
}

// candidates returns the types of a reader's union that writer may fit, by
// their kinds and names. Two unions of thousands of types make millions of
// pairs, too many to keep a comparison for each.
func (c *SchemaCompatibility) candidates(reader *UnionSchema, writer Schema) []Schema {
	var types []Schema
	for _, schema := range reader.types {
		if schema.Type() == Ref {
			schema = schema.(*RefSchema).Schema()
		}
		if schema.Type() != writer.Type() {
			if isPromotable(writer.Type(), schema.Type()) {
				types = append(types, schema)
			}
			continue
		}
		named, ok := schema.(NamedSchema)
		if !ok || c.namesMatch(named, writer.(NamedSchema)) {
			types = append(types, schema)
		}
	}
	return types
}

func (c *SchemaCompatibility) namesMatch(reader, writer NamedSchema) bool {
	return reader.Name() == writer.Name() || slices.Contains(reader.Aliases(), writer.FullName())
}

func (c *SchemaCompatibility) checkSchemaName(reader, writer NamedSchema) error {
	if !c.namesMatch(reader, writer) {
		return fmt.Errorf("reader schema %s and writer schema %s  names do not match", reader.FullName(), writer.FullName())
	}

	return nil
}

func (c *SchemaCompatibility) checkFixedSize(reader, writer *FixedSchema) error {
	if reader.Size() != writer.Size() {
		return fmt.Errorf("%s reader and writer fixed sizes do not match", reader.FullName())
	}

	return nil
}

func (c *SchemaCompatibility) checkEnumSymbols(reader, writer *EnumSchema) error {
	readerSymbols := reader.Symbols()
	symbolSet := make(map[string]struct{}, len(readerSymbols))
	for _, symbol := range readerSymbols {
		symbolSet[symbol] = struct{}{}
	}

	for _, symbol := range writer.Symbols() {
		if _, ok := symbolSet[symbol]; !ok {
			return fmt.Errorf("reader %s is missing symbol %s", reader.FullName(), symbol)
		}
	}

	return nil
}

func (c *SchemaCompatibility) identicalEnumSymbols(reader, writer *EnumSchema) bool {
	if len(reader.symbols) != len(writer.symbols) {
		return false
	}
	for i := range len(reader.symbols) {
		if reader.symbols[i] != writer.symbols[i] {
			return false
		}
	}
	return true
}

func (c *compatibilityOperation) checkRecordFields(reader, writer *RecordSchema, user *comparison) error {
	written := make(map[*Field][]*Field, len(reader.fields))
	for i, field := range readerFields(reader, writer) {
		written[field] = append(written[field], writer.fields[i])
	}
	for _, field := range reader.Fields() {
		if len(written[field]) == 0 && !field.HasDefault() {
			return fmt.Errorf("reader field %s is missing in writer schema and has no default", field.Name())
		}
		for _, f := range written[field] {
			c.compare(field.Type(), f.Type(), user)
		}
	}

	return nil
}

// readerFields returns, for each field of writer, the field of reader that is
// read from it, or nil: the first with its name, or with its name as an alias.
// An alias is for a writer that does not know the field's own name, so it does
// not count if the writer has a field of that name.
func readerFields(reader, writer *RecordSchema) []*Field {
	written := make(map[string]struct{}, len(writer.fields))
	for _, f := range writer.fields {
		written[f.name] = struct{}{}
	}
	from := make(map[string]*Field, len(reader.fields))
	add := func(name string, f *Field) {
		if _, ok := from[name]; !ok {
			from[name] = f
		}
	}
	for _, f := range reader.fields {
		add(f.name, f)
		if _, ok := written[f.name]; ok {
			continue
		}
		for _, alias := range f.aliases {
			add(alias, f)
		}
	}
	fields := make([]*Field, len(writer.fields))
	for i, f := range writer.fields {
		fields[i] = from[f.name]
	}
	return fields
}

// Resolve returns a composite schema that allows decoding data written by the writer schema,
// and makes necessary adjustments to support the reader schema.
//
// It fails if the writer and reader schemas are not compatible.
func (c *SchemaCompatibility) Resolve(reader, writer Schema) (Schema, error) {
	op := compatibilityOperation{cache: make(map[compatKey]*comparison)}
	if err := op.compatible(reader, writer); err != nil {
		return nil, err
	}

	return op.resolve(reader, writer, &resolution{
		types:  make(map[compatKey]NamedSchema),
		absent: make(map[*Field]*Field),
	})
}

// resolution holds what resolve has made so far.
type resolution struct {
	// types holds what became of each pair of records, and of enums. A
	// recursive schema meets a record again inside itself, and resolving it
	// afresh there would never end; it refers to the record being resolved
	// instead, as a parsed schema refers to a named type it has defined.
	types map[compatKey]NamedSchema
	// absent holds, for each field of the reader that a record of the writer
	// lacks, the field that takes the default instead. It is the same for all
	// such records, of which a writer can have many for one of the reader.
	absent map[*Field]*Field
}

// resolve requires the reader's schema to be already compatible with the writer's.
func (c *compatibilityOperation) resolve(reader, writer Schema, res *resolution) (Schema, error) {
	if reader.Type() == Ref {
		reader = reader.(*RefSchema).Schema()
	}
	if writer.Type() == Ref {
		writer = writer.(*RefSchema).Schema()
	}

	if writer.Type() == Union {
		schemas := make([]Schema, 0)
		for _, schema := range writer.(*UnionSchema).Types() {
			sch, err := c.resolve(reader, schema, res)
			if err != nil {
				return nil, err
			}
			schemas = append(schemas, sch)
		}
		// Do not use NewUnionSchema: resolved unions follow writer positions, so
		// different writer branches can resolve to the same reader type.
		return &UnionSchema{types: schemas}, nil
	}

	if writer.Type() != reader.Type() {
		if reader.Type() == Union {
			// One of them fits, as reader does, so there is no need to compare the
			// last. Most often it is the only one, and to compare what it holds
			// again at each level of unions within each other would take time in
			// proportion to the square of the levels.
			types := c.candidates(reader.(*UnionSchema), writer)
			for i, schema := range types {
				if i < len(types)-1 && c.compatible(schema, writer) != nil {
					continue
				}
				return c.resolve(schema, writer, res)
			}

			return nil, fmt.Errorf("reader union lacking writer schema %s", writer.Type())
		}

		if isPromotable(writer.Type(), reader.Type()) {
			r := NewPrimitiveSchema(reader.Type(), reader.(*PrimitiveSchema).Logical())
			r.encodedType = writer.Type()
			return r, nil
		}

		return nil, fmt.Errorf("failed to resolve composite schema for %s and %s", reader.Type(), writer.Type())
	}

	if isNative(writer.Type()) || writer.Type() == Fixed {
		return reader, nil
	}

	if writer.Type() == Enum {
		return c.resolveEnum(reader.(*EnumSchema), writer.(*EnumSchema), res)
	}

	if writer.Type() == Array {
		schema, err := c.resolve(reader.(*ArraySchema).Items(), writer.(*ArraySchema).Items(), res)
		if err != nil {
			return nil, err
		}
		return NewArraySchema(schema), nil
	}

	if writer.Type() == Map {
		schema, err := c.resolve(reader.(*MapSchema).Values(), writer.(*MapSchema).Values(), res)
		if err != nil {
			return nil, err
		}
		return NewMapSchema(schema), nil
	}

	if writer.Type() == Record {
		return c.resolveRecord(reader, writer, res)
	}

	return nil, fmt.Errorf("failed to resolve composite schema for %s and %s", reader.Type(), writer.Type())
}

func (c *compatibilityOperation) resolveEnum(reader, writer *EnumSchema, res *resolution) (Schema, error) {
	key := compatKey{reader: reader, writer: writer}
	if enum, ok := res.types[key]; ok {
		return enum, nil
	}

	if err := c.checkEnumSymbols(reader, writer); err != nil && !reader.HasDefault() {
		return nil, err
	}
	enum := reader
	if !c.identicalEnumSymbols(reader, writer) {
		enum, _ = NewEnumSchema(reader.Name(), reader.Namespace(), reader.Symbols(),
			WithAliases(reader.Aliases()),
			WithDefault(reader.Default()),
		)
		enum.encodedSymbols = writer.Symbols()
	}
	res.types[key] = enum
	return enum, nil
}

func (c *compatibilityOperation) resolveRecord(reader, writer Schema, res *resolution) (Schema, error) {
	w := writer.(*RecordSchema)
	r := reader.(*RecordSchema)

	key := compatKey{reader: r, writer: w}
	if rec, ok := res.types[key]; ok {
		return NewRefSchema(rec), nil
	}
	// The record exists before its fields, so that they can refer to it.
	// Nothing reads its fingerprint until resolve returns.
	rec, err := NewRecordSchema(r.Name(), r.Namespace(), nil, WithAliases(r.Aliases()))
	if err != nil {
		return nil, err
	}
	res.types[key] = rec

	fields := make([]*Field, 0)
	seen := make(map[string]struct{})
	read := readerFields(r, w)

	for i, wf := range w.Fields() {
		rf := read[i]
		if rf == nil {
			// The field was not found in the reader schema, it should be ignored.
			f, _ := NewField(wf.Name(), wf.Type(), WithAliases(wf.aliases), WithOrder(wf.order))
			f.def = wf.def
			f.hasDef = wf.hasDef
			f.action = FieldIgnore
			fields = append(fields, f)
			continue
		}

		ft, err := c.resolve(rf.Type(), wf.Type(), res)
		if err != nil {
			return nil, err
		}
		f, _ := NewField(rf.Name(), ft, WithAliases(rf.aliases), WithOrder(rf.order))
		f.def = rf.def
		f.hasDef = rf.hasDef
		fields = append(fields, f)

		seen[rf.Name()] = struct{}{}
	}

	for _, rf := range r.Fields() {
		if _, ok := seen[rf.Name()]; ok {
			// This field has already been seen.
			continue
		}

		// The schemas are already known to be compatible, so there must be a default on
		// the field in the writer. Use the default.

		f, ok := res.absent[rf]
		if !ok {
			f, _ = NewField(rf.Name(), rf.Type(), WithAliases(rf.aliases), WithOrder(rf.order))
			f.def = rf.def
			f.hasDef = rf.hasDef
			f.action = FieldSetDefault
			res.absent[rf] = f
		}
		fields = append(fields, f)
	}

	rec.fields = fields
	return rec, nil
}

func isNative(typ Type) bool {
	switch typ {
	case Null, Boolean, Int, Long, Float, Double, Bytes, String:
		return true
	default:
		return false
	}
}

func isPromotable(writerTyp, readerType Type) bool {
	switch writerTyp {
	case Int:
		return readerType == Long || readerType == Float || readerType == Double
	case Long:
		return readerType == Float || readerType == Double
	case Float:
		return readerType == Double
	case String:
		return readerType == Bytes
	case Bytes:
		return readerType == String
	default:
		return false
	}
}
