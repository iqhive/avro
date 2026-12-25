// Package schemax holds what the other packages need to do with schemas and the
// avro package does not offer.
package schemax

import (
	"encoding/json"

	"github.com/iqhive/avro/v2"
)

// Complete returns schema with one definition of every type that it names,
// where it first names it: schema itself, or a copy if it is not so. A schema
// from a cache, or a part of another schema, can name a type that is defined
// elsewhere, and a reader cannot parse what it prints. A reader that parses it
// with the cache known has the types of that, so if schema needs no other
// Complete returns it as it is. It fails when it cannot make the copy, as of a
// schema that holds unlike types of one name.
func Complete(schema avro.Schema, known *avro.SchemaCache) (avro.Schema, error) {
	if isComplete(schema, known, map[string]bool{}) {
		return schema, nil
	}

	// The parser puts the definition of a type of its cache where a schema
	// first names it.
	types := Types(schema)
	if named, ok := schema.(avro.NamedSchema); ok {
		schema = avro.NewRefSchema(named)
	}
	text, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}
	return avro.ParseBytesWithCache(text, "", types)
}

// isComplete reports whether schema prints one definition of each type that is
// not in known, ahead of any other place that names it. met holds the types
// defined or taken from known so far.
func isComplete(schema avro.Schema, known *avro.SchemaCache, met map[string]bool) bool {
	switch s := schema.(type) {
	case *avro.RefSchema:
		name := s.Schema().FullName()
		if met[name] {
			return true
		}
		typ := known.Get(name)
		met[name] = typ != nil && typ.CacheFingerprint() == s.CacheFingerprint()
		return met[name]
	case *avro.ArraySchema:
		return isComplete(s.Items(), known, met)
	case *avro.MapSchema:
		return isComplete(s.Values(), known, met)
	case *avro.UnionSchema:
		for _, typ := range s.Types() {
			if !isComplete(typ, known, met) {
				return false
			}
		}
	case avro.NamedSchema:
		if met[s.FullName()] {
			return false
		}
		met[s.FullName()] = true
		if record, ok := s.(*avro.RecordSchema); ok {
			for _, f := range record.Fields() {
				if !isComplete(f.Type(), known, met) {
					return false
				}
			}
		}
	}
	return true
}

// Types returns a cache of every named type that schema holds or names.
func Types(schema avro.Schema) *avro.SchemaCache {
	types := &avro.SchemaCache{}
	addTypes(schema, types)
	return types
}

func addTypes(schema avro.Schema, types *avro.SchemaCache) {
	switch s := schema.(type) {
	case *avro.RefSchema:
		addTypes(s.Schema(), types)
	case *avro.ArraySchema:
		addTypes(s.Items(), types)
	case *avro.MapSchema:
		addTypes(s.Values(), types)
	case *avro.UnionSchema:
		for _, typ := range s.Types() {
			addTypes(typ, types)
		}
	case avro.NamedSchema:
		if types.Get(s.FullName()) != nil {
			return
		}
		types.Add(s.FullName(), avro.NewRefSchema(s))
		if record, ok := s.(*avro.RecordSchema); ok {
			for _, f := range record.Fields() {
				addTypes(f.Type(), types)
			}
		}
	}
}
