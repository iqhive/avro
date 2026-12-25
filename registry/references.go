package registry

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/iqhive/avro/v2"
)

// maxReferences is the most schemas that the references of one schema may lead
// to, and so the deepest that references may nest. A registry could otherwise
// keep the client fetching for as long as it named further schemas.
const maxReferences = 1000

// latestVersion is how a reference asks for the newest version of a subject.
const latestVersion = -1

// resolver finds the schemas that one schema references. Each of them is parsed
// with the versions that it references itself and with no other, so that a type
// never comes from a version that something else has read.
type resolver struct {
	client *Client
	// met holds the versions referenced so far, by subject and version, each
	// nil until it is parsed.
	met map[SchemaReference]*reference
}

// reference is a schema that others reference.
type reference struct {
	schema avro.Schema
	// types holds the types that the schema's own text defines, by full name.
	types map[string]avro.Schema
	// refs holds what the schema references itself, in the order it lists them.
	refs []*reference
}

// hasAlias reports whether a type that the schema's own text defines has an
// alias.
func (r *reference) hasAlias() bool {
	for _, typ := range r.types {
		if ref, ok := typ.(*avro.RefSchema); ok && len(ref.Schema().Aliases()) > 0 {
			return true
		}
	}
	return false
}

// resolve returns the schemas that refs, listed by a schema of subject, stand
// for, each once.
func (r *resolver) resolve(ctx context.Context, subject string, refs []SchemaReference) ([]*reference, error) {
	var resolved []*reference
	for _, ref := range refs {
		got, err := r.fetch(ctx, inContextOf(subject, ref.Subject), ref.Version)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(resolved, got) {
			resolved = append(resolved, got)
		}
	}
	return resolved, nil
}

// fetch returns a version of subject, parsed with what it references in turn.
// An error names the schema it is about, and not every one on the way there,
// of which a registry could make a thousand.
func (r *resolver) fetch(ctx context.Context, subject string, version int) (*reference, error) {
	key := SchemaReference{Subject: subject, Version: version}
	if got, ok := r.met[key]; ok {
		if got == nil {
			return nil, fmt.Errorf("version %d of subject %q leads back to itself through its references", version, subject)
		}
		return got, nil
	}
	if len(r.met) == maxReferences {
		return nil, fmt.Errorf("references lead to more than %d schemas", maxReferences)
	}
	r.met[key] = nil

	p := "subjects/" + pathSegment(subject) + "/versions/" + strconv.Itoa(version)
	if version != latestVersion {
		// A referenced version can be soft-deleted once the schemas that
		// reference it are, and those can still be read by id.
		p += "?deleted=true"
	}
	var resp schemaPayload
	if err := r.client.request(ctx, http.MethodGet, p, nil, &resp); err != nil {
		return nil, fmt.Errorf("getting referenced version %d of subject %q: %w", version, subject, err)
	}

	refs, err := r.resolve(ctx, subject, resp.References)
	if err != nil {
		return nil, err
	}
	got, _, err := parseWith(resp.Schema, refs)
	if err != nil {
		return nil, fmt.Errorf("parsing referenced version %d of subject %q: %w", version, subject, err)
	}
	r.met[key] = got
	return got, nil
}

// parseWith parses text, which can name the types of refs and those that refs
// reference in turn. It returns a cache of those types and text's own as well.
func parseWith(text string, refs []*reference) (*reference, *avro.SchemaCache, error) {
	given := typesOf(refs)
	cache := &avro.SchemaCache{}
	for name, typ := range given {
		cache.Add(name, typ)
	}
	schema, err := avro.ParseWithCache(text, "", cache)
	if err != nil {
		return nil, nil, err
	}

	parsed := &reference{schema: schema, types: map[string]avro.Schema{}, refs: refs}
	for name := range namesIn(schema, map[string]bool{}) {
		// The parse put what text defines in place of what it was given.
		if typ := cache.Get(name); typ != given[name] {
			parsed.types[name] = typ
		}
	}
	return parsed, cache, nil
}

// inContextOf returns the subject that a schema of parent references as
// subject: one in parent's context, when parent's name holds one, as in
// ":.context:subject", and subject's does not.
func inContextOf(parent, subject string) string {
	if !strings.HasPrefix(parent, ":.") || strings.HasPrefix(subject, ":.") {
		return subject
	}
	name, _, _ := strings.Cut(parent[1:], ":")
	return ":" + name + ":" + subject
}

// typesOf returns the types that a schema with the references refs can name.
// Where refs lead to more than one type of a name, a reference to the type
// itself comes first, then a type that a reference defines within its own, and
// then one that a reference references in turn. Of two alike in that, the one
// listed first comes first, as it does in Confluent's Java client.
func typesOf(refs []*reference) map[string]avro.Schema {
	types := map[string]avro.Schema{}
	offer := func(name string, typ avro.Schema) {
		if _, ok := types[name]; !ok {
			types[name] = typ
		}
	}

	for _, ref := range refs {
		if named, ok := ref.schema.(avro.NamedSchema); ok {
			if typ, ok := ref.types[named.FullName()]; ok {
				offer(named.FullName(), typ)
			}
		}
	}
	for _, ref := range refs {
		for name, typ := range ref.types {
			offer(name, typ)
		}
	}

	seen := map[*reference]bool{}
	var walk func(refs []*reference)
	walk = func(refs []*reference) {
		for _, ref := range refs {
			if seen[ref] {
				continue
			}
			seen[ref] = true
			for name, typ := range ref.types {
				offer(name, typ)
			}
			walk(ref.refs)
		}
	}
	walk(refs)
	return types
}

// namesIn adds the full name of every named type in schema to names, and
// returns names.
func namesIn(schema avro.Schema, names map[string]bool) map[string]bool {
	switch s := schema.(type) {
	case *avro.RefSchema:
		namesIn(s.Schema(), names)
	case *avro.ArraySchema:
		namesIn(s.Items(), names)
	case *avro.MapSchema:
		namesIn(s.Values(), names)
	case *avro.UnionSchema:
		for _, typ := range s.Types() {
			namesIn(typ, names)
		}
	case avro.NamedSchema:
		if names[s.FullName()] {
			return names
		}
		names[s.FullName()] = true
		if record, ok := s.(*avro.RecordSchema); ok {
			for _, field := range record.Fields() {
				namesIn(field.Type(), names)
			}
		}
	}
	return names
}
