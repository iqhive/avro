package registry_test

// Regression tests for defects found in iqhive/avro after the fork from
// hamba/avro and iskorotkov/avro.

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/registry"
)

// A subject was joined into the request path unescaped, and the path was
// then cleaned, so a subject holding "/", "?", "#" or ".." reached another
// endpoint: DeleteSubject of "../config" sent a DELETE for the registry's
// global configuration.
func TestFix_SubjectIsEscapedInTheRequestPath(t *testing.T) {
	var method, path, query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, query = r.Method, r.URL.EscapedPath(), r.URL.RawQuery
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()
	client, err := registry.NewClient(srv.URL)
	require.NoError(t, err)

	for subject, want := range map[string]string{
		"../config": "/subjects/..%2Fconfig",
		"a/b?x=1#f": "/subjects/a%2Fb%3Fx=1%23f",
		"..":        "/subjects/%2E%2E",
	} {
		_, err := client.DeleteSubject(t.Context(), subject)
		require.NoError(t, err)
		assert.Equal(t, http.MethodDelete, method)
		assert.Equal(t, want, path, "the path for subject %q", subject)
		assert.Empty(t, query, "the query for subject %q", subject)

		_, err = client.GetVersions(t.Context(), subject)
		require.NoError(t, err)
		assert.Equal(t, want+"/versions", path, "the path for subject %q", subject)
		assert.Empty(t, query, "the query for subject %q", subject)
	}
}

// A message whose payload encodes to no bytes, such as an empty record, was
// refused as too short: the decoder wanted a byte after the 5-byte header.
func TestFix_DecodeEmptyPayload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"schema":"{\"type\":\"record\",\"name\":\"Empty\",\"fields\":[]}"}`))
	}))
	defer srv.Close()
	client, err := registry.NewClient(srv.URL)
	require.NoError(t, err)

	var v struct{}
	assert.NoError(t, registry.NewDecoder(client).Decode(t.Context(), []byte{0, 0, 0, 0, 1}, &v))
}

// version is one version of a subject, as a registry stores it.
type version struct {
	subject string
	number  int
	schema  string
	refs    []registry.SchemaReference
	// deleted is whether it is soft-deleted, so that only its id, or a request
	// for deleted versions too, still finds it.
	deleted bool
}

// serve returns a client of a registry that holds stored (see startRegistry).
func serve(t *testing.T, stored ...version) *registry.Client {
	t.Helper()
	client, err := registry.NewClient(startRegistry(t, stored...))
	require.NoError(t, err)
	return client
}

// startRegistry returns the URL of a registry that holds stored, where the id
// of each is its place in the list, from 1. The registry answers every request
// to register or to look up a schema with id 1.
func startRegistry(t *testing.T, stored ...version) string {
	t.Helper()
	answer := func(w http.ResponseWriter, found func(id int, v version) bool) {
		for i, v := range stored {
			if found(i+1, v) {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id": i + 1, "subject": v.subject, "version": v.number, "schema": v.schema, "references": v.refs,
				})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error_code":40402,"message":"Version not found."}`))
	}
	registered := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"id":1}`)) }

	mux := http.NewServeMux()
	mux.HandleFunc("POST /subjects/{subject}", registered)
	mux.HandleFunc("POST /subjects/{subject}/versions", registered)
	mux.HandleFunc("GET /schemas/ids/{id}", func(w http.ResponseWriter, r *http.Request) {
		answer(w, func(id int, _ version) bool { return strconv.Itoa(id) == r.PathValue("id") })
	})
	mux.HandleFunc("GET /subjects/{subject}/versions/{version}", func(w http.ResponseWriter, r *http.Request) {
		number := r.PathValue("version")
		answer(w, func(_ int, v version) bool {
			return v.subject == r.PathValue("subject") && (number == "latest" || number == strconv.Itoa(v.number)) &&
				(!v.deleted || r.URL.Query().Get("deleted") == "true")
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// ref is a reference to version number of subject, for the type called name.
func ref(name, subject string, number int) registry.SchemaReference {
	return registry.SchemaReference{Name: name, Subject: subject, Version: number}
}

// waysToGet returns every way to get version 1 of subject, its only version,
// whose id is id.
func waysToGet(t *testing.T, client *registry.Client, subject string, id int) map[string]func() (avro.Schema, error) {
	t.Helper()
	return map[string]func() (avro.Schema, error){
		"GetSchema":          func() (avro.Schema, error) { return client.GetSchema(t.Context(), id) },
		"GetSchemaByVersion": func() (avro.Schema, error) { return client.GetSchemaByVersion(t.Context(), subject, 1) },
		"GetLatestSchema":    func() (avro.Schema, error) { return client.GetLatestSchema(t.Context(), subject) },
		"GetSchemaInfo": func() (avro.Schema, error) {
			info, err := client.GetSchemaInfo(t.Context(), subject, 1)
			return info.Schema, err
		},
		"GetLatestSchemaInfo": func() (avro.Schema, error) {
			info, err := client.GetLatestSchemaInfo(t.Context(), subject)
			return info.Schema, err
		},
	}
}

// waysToRegister returns every way to get the schema that text, which lists
// refs, is by registering it or by asking for its id.
func waysToRegister(t *testing.T, client *registry.Client, text string, refs ...registry.SchemaReference) map[string]func() (avro.Schema, error) {
	t.Helper()
	return map[string]func() (avro.Schema, error){
		"CreateSchema": func() (avro.Schema, error) {
			_, schema, err := client.CreateSchema(t.Context(), "order", text, refs...)
			return schema, err
		},
		"IsRegisteredWithRefs": func() (avro.Schema, error) {
			_, schema, err := client.IsRegisteredWithRefs(t.Context(), "order", text, refs...)
			return schema, err
		},
	}
}

// The client parsed every schema into avro.DefaultSchemaCache. A registry whose
// schema defined a type by the name of one of the application's replaced the
// type there, so the next schema the application parsed that named it got the
// registry's definition, with no error.
func TestFix_ARegistrySchemaCannotReplaceTheApplicationsTypes(t *testing.T) {
	client := serve(t, version{subject: "order", number: 1, schema: `{"type":"record","name":"regfix.trust.Order","fields":[
		{"name":"id","type":"long"},{"name":"x","type":"long"}]}`})

	for name, get := range waysToGet(t, client, "order", 1) {
		t.Run(name, func(t *testing.T) {
			order := avro.MustParse(`{"type":"record","name":"regfix.trust.Order","fields":[{"name":"id","type":"string"}]}`)
			_, err := get()
			require.NoError(t, err)

			basket, err := avro.Parse(`{"type":"record","name":"regfix.trust.Basket","fields":[
				{"name":"order","type":"regfix.trust.Order"}]}`)
			require.NoError(t, err)
			assert.Equal(t, order.String(), basket.(*avro.RecordSchema).Fields()[0].Type().String())
		})
	}
}

// The client dropped the references of a schema. A type that the schema took
// from another subject was unknown until something in the program had parsed a
// version of it, and then was that version, whichever one the schema
// referenced: its messages decoded into wrong values, with no error.
func TestFix_AReferencedTypeHasTheReferencedVersion(t *testing.T) {
	const (
		money1 = `{"type":"record","name":"regfix.refs.Money","fields":[{"name":"amount","type":"long"}]}`
		money2 = `{"type":"record","name":"regfix.refs.Money","fields":[{"name":"currency","type":"string"},{"name":"amount","type":"long"}]}`
		order  = `{"type":"record","name":"regfix.refs.Order","fields":[{"name":"total","type":"regfix.refs.Money"}]}`
	)
	toMoney2 := ref("regfix.refs.Money", "money", 2)
	client := serve(
		t,
		version{subject: "money", number: 1, schema: money1},
		version{subject: "money", number: 2, schema: money2},
		version{subject: "order", number: 1, schema: order, refs: []registry.SchemaReference{toMoney2}},
	)
	want := avro.MustParse(`{"type":"record","name":"regfix.refs.Order","fields":[{"name":"total","type":` + money2 + `}]}`)

	ways := waysToGet(t, client, "order", 3)
	maps.Copy(ways, waysToRegister(t, client, order, toMoney2))

	// Something in the program reads the other version last.
	_, err := client.GetSchemaByVersion(t.Context(), "money", 1)
	require.NoError(t, err)

	for name, get := range ways {
		t.Run(name, func(t *testing.T) {
			got, err := get()
			require.NoError(t, err)
			assert.Equal(t, want.String(), got.String())
		})
	}

	t.Run("Decode", func(t *testing.T) {
		sent := map[string]any{"total": map[string]any{"currency": "NZD", "amount": int64(250)}}
		payload, err := avro.Marshal(want, sent)
		require.NoError(t, err)

		var got any
		require.NoError(t, registry.NewDecoder(client).Decode(t.Context(), append([]byte{0, 0, 0, 0, 3}, payload...), &got))
		assert.Equal(t, sent, got)
	})
}

// The library finds a type by its aliases too, which Avro does not. A schema
// that gives one of its own types the name of a referenced type as an alias, as
// a new version of that type would have, parsed without its references, and the
// name stood for its own type: messages decoded into wrong values, with no
// error.
func TestFix_AnAliasDoesNotStandInForAReferencedType(t *testing.T) {
	const order = `{"name":"regfix.alias.Order","type":"record","fields":[{"name":"id","type":"long"},{"name":"qty","type":"int"}]}`
	basket := func(own string) string {
		return `{"type":"record","name":"regfix.alias.Basket","fields":[
			{"name":"own","type":` + own + `},{"name":"order","type":"regfix.alias.Order"}]}`
	}
	for name, schema := range map[string]string{
		"the schema's": `{"type":"record","name":"regfix.alias.OrderV2","aliases":["regfix.alias.Order"],"fields":[
			{"name":"id","type":"long"},{"name":"replaces","type":["null","regfix.alias.Order"]}]}`,
		"a record's": basket(`{"type":"array","items":{"type":"record","name":"regfix.alias.OrderV2","aliases":["Order"],"fields":[
			{"name":"id","type":"long"}]}}`),
		"an enum's":      basket(`{"type":"map","values":{"type":"enum","name":"regfix.alias.Kind","aliases":["Order"],"symbols":["A"]}}`),
		"a fixed type's": basket(`["null",{"type":"fixed","name":"regfix.alias.Key","aliases":["Order"],"size":2}]`),
	} {
		t.Run(name, func(t *testing.T) {
			toOrder := ref("regfix.alias.Order", "order", 1)
			client := serve(
				t,
				version{subject: "order", number: 1, schema: order},
				version{subject: "basket", number: 1, schema: schema, refs: []registry.SchemaReference{toOrder}},
			)

			ways := waysToGet(t, client, "basket", 2)
			maps.Copy(ways, waysToRegister(t, client, schema, toOrder))
			for name, get := range ways {
				got, err := get()
				require.NoError(t, err, name)
				assert.Contains(t, got.String(), order, name)
			}
		})
	}
}

// A referenced schema's own references were dropped too. Every schema on the
// way is built from the versions that it references itself, one that two of
// them reference included, and a schema may name a type that only its
// references reference, as the registries allow.
func TestFix_NestedReferencesAreResolved(t *testing.T) {
	money := ref("regfix.nested.Money", "money", 1)
	client := serve(
		t,
		version{subject: "money", number: 1, schema: `{"type":"record","name":"regfix.nested.Money","fields":[{"name":"amount","type":"long"}]}`},
		version{
			subject: "line", number: 1, refs: []registry.SchemaReference{money},
			schema: `{"type":"record","name":"regfix.nested.Line","fields":[{"name":"price","type":"regfix.nested.Money"}]}`,
		},
		version{
			subject: "tax", number: 1, refs: []registry.SchemaReference{money},
			schema: `{"type":"record","name":"regfix.nested.Tax","fields":[{"name":"due","type":"regfix.nested.Money"}]}`,
		},
		version{
			subject: "order", number: 1,
			refs: []registry.SchemaReference{ref("regfix.nested.Line", "line", 1), ref("regfix.nested.Tax", "tax", 1)},
			schema: `{"type":"record","name":"regfix.nested.Order","fields":[
				{"name":"lines","type":{"type":"array","items":"regfix.nested.Line"}},
				{"name":"tax","type":["null","regfix.nested.Tax"]},
				{"name":"total","type":"regfix.nested.Money"}]}`,
		},
	)

	got, err := client.GetSchema(t.Context(), 4)
	require.NoError(t, err)
	assert.Equal(t, `{"name":"regfix.nested.Order","type":"record","fields":[`+
		`{"name":"lines","type":{"type":"array","items":{"name":"regfix.nested.Line","type":"record","fields":[`+
		`{"name":"price","type":{"name":"regfix.nested.Money","type":"record","fields":[{"name":"amount","type":"long"}]}}]}}},`+
		`{"name":"tax","type":["null",{"name":"regfix.nested.Tax","type":"record","fields":[`+
		`{"name":"due","type":"regfix.nested.Money"}]}]},`+
		`{"name":"total","type":"regfix.nested.Money"}]}`, got.String())
}

// A schema and one it references can reference two versions of a type, as when
// the type's newest version was registered after the referenced schema. Avro
// allows a name one definition in a schema, so the client refuses such a schema
// where the versions are unlike. It used whichever version it had read last for
// both.
func TestFix_ReferencesToTwoVersionsOfATypeAreRefused(t *testing.T) {
	client := serve(
		t,
		version{subject: "money", number: 1, schema: `{"type":"record","name":"regfix.two.Money","fields":[{"name":"amount","type":"long"}]}`},
		version{subject: "money", number: 2, schema: `{"type":"record","name":"regfix.two.Money","fields":[
			{"name":"currency","type":"string"},{"name":"amount","type":"long"}]}`},
		version{
			subject: "line", number: 1, refs: []registry.SchemaReference{ref("regfix.two.Money", "money", 1)},
			schema: `{"type":"record","name":"regfix.two.Line","fields":[{"name":"price","type":"regfix.two.Money"}]}`,
		},
		version{
			subject: "order", number: 1,
			refs: []registry.SchemaReference{ref("regfix.two.Money", "money", 2), ref("regfix.two.Line", "line", 1)},
			schema: `{"type":"record","name":"regfix.two.Order","fields":[
				{"name":"total","type":"regfix.two.Money"},{"name":"line","type":"regfix.two.Line"}]}`,
		},
	)

	// The program reads what the schema references first.
	for _, id := range []int{2, 1, 3} {
		_, err := client.GetSchema(t.Context(), id)
		require.NoError(t, err)
	}
	for name, get := range waysToGet(t, client, "order", 4) {
		t.Run(name, func(t *testing.T) {
			_, err := get()
			assert.ErrorContains(t, err, "regfix.two.Money")
		})
	}
}

// Two versions of a type that differ in no more than docs, defaults and the like
// can share a schema, and then each place holds the version that was referenced
// for it: a reader uses its default.
func TestFix_VersionsThatShareASchemaAreNotMixedUp(t *testing.T) {
	const money = `{"type":"record","name":"regfix.alike.Money","fields":[{"name":"currency","type":"string","default":"`
	client := serve(
		t,
		version{subject: "money", number: 1, schema: money + `AUD"}]}`},
		version{subject: "money", number: 2, schema: money + `NZD"}]}`},
		version{
			subject: "line", number: 1, refs: []registry.SchemaReference{ref("regfix.alike.Money", "money", 1)},
			schema: `{"type":"record","name":"regfix.alike.Line","fields":[{"name":"price","type":"regfix.alike.Money"}]}`,
		},
		version{
			subject: "order", number: 1,
			refs: []registry.SchemaReference{ref("regfix.alike.Money", "money", 2), ref("regfix.alike.Line", "line", 1)},
			schema: `{"type":"record","name":"regfix.alike.Order","fields":[
				{"name":"total","type":"regfix.alike.Money"},{"name":"line","type":"regfix.alike.Line"}]}`,
		},
	)

	order, err := client.GetSchema(t.Context(), 4)
	require.NoError(t, err)

	fields := func(schema avro.Schema) []*avro.Field {
		if named, ok := schema.(*avro.RefSchema); ok {
			schema = named.Schema()
		}
		return schema.(*avro.RecordSchema).Fields()
	}
	total, line := fields(order)[0].Type(), fields(order)[1].Type()
	assert.Equal(t, "NZD", fields(total)[0].Default(), "the version that the schema references")
	assert.Equal(t, "AUD", fields(fields(line)[0].Type())[0].Default(), "the version that the line references")
}

// A registry lets a referenced version be soft-deleted once the schemas that
// reference it are, and still serves those by id, for the data written with
// them. A plain request for the version then finds nothing.
func TestFix_ADeletedReferenceIsStillFound(t *testing.T) {
	client := serve(
		t,
		version{subject: "money", number: 1, deleted: true, schema: `{"type":"record","name":"regfix.deleted.Money","fields":[{"name":"amount","type":"long"}]}`},
		version{
			subject: "order", number: 1, deleted: true, refs: []registry.SchemaReference{ref("regfix.deleted.Money", "money", 1)},
			schema: `{"type":"record","name":"regfix.deleted.Order","fields":[{"name":"total","type":"regfix.deleted.Money"}]}`,
		},
	)

	got, err := client.GetSchema(t.Context(), 2)
	require.NoError(t, err)
	assert.Contains(t, got.String(), `{"name":"amount","type":"long"}`)
}

// A subject can name a context of the registry, as in ":.test:order". What a
// schema there references is in the same context, unless the reference names
// another: looked up as it stands, it would find the default context's subject
// of the same name.
func TestFix_AReferenceIsReadInItsSchemasContext(t *testing.T) {
	const money = `{"type":"record","name":"regfix.context.Money","fields":[{"name":"`
	order := func(refs ...registry.SchemaReference) version {
		return version{
			number: 1, refs: refs,
			schema: `{"type":"record","name":"regfix.context.Order","fields":[{"name":"total","type":"regfix.context.Money"}]}`,
		}
	}
	unqualified := order(ref("regfix.context.Money", "money", 1))
	unqualified.subject = ":.test:order"
	qualified := order(ref("regfix.context.Money", ":.:money", 1))
	qualified.subject = ":.test:order-of-default"

	client := serve(
		t,
		version{subject: "money", number: 1, schema: money + `none","type":"long"}]}`},
		version{subject: ":.:money", number: 1, schema: money + `default","type":"long"}]}`},
		version{subject: ":.test:money", number: 1, schema: money + `test","type":"long"}]}`},
		unqualified,
		qualified,
	)

	for subject, want := range map[string]string{unqualified.subject: "test", qualified.subject: "default"} {
		got, err := client.GetSchemaByVersion(t.Context(), subject, 1)
		require.NoError(t, err)
		assert.Contains(t, got.String(), `{"name":"`+want+`","type":"long"}`, subject)
	}
}

// Version 2 of the order differs from version 1 in one thing: its payment holds
// the newer Money, whose currency is AUD if a program does not say. Both orders
// hold both versions of Money, so their texts are the same, and one Config
// wrote the payment of the second in NZD, as in the first.
func TestFix_VersionsOfASchemaShareNoCodec(t *testing.T) {
	money := func(currency string) string {
		return `{"type":"record","name":"shop.Money","fields":[{"name":"amount","type":"int"},{"name":"currency","type":"string","default":"` + currency + `"}]}`
	}
	holder := func(name string) string {
		return `{"type":"record","name":"shop.` + name + `","fields":[{"name":"total","type":"shop.Money"}]}`
	}
	moneyRef := func(number int) []registry.SchemaReference {
		return []registry.SchemaReference{ref("shop.Money", "money", number)}
	}
	parts := func(payment int) []registry.SchemaReference {
		return []registry.SchemaReference{ref("shop.Invoice", "invoice", 1), ref("shop.Refund", "refund", 1), ref("shop.Payment", "payment", payment)}
	}
	const order = `{"type":"record","name":"shop.Order","fields":[
		{"name":"invoice","type":"shop.Invoice"},{"name":"refund","type":"shop.Refund"},{"name":"payment","type":"shop.Payment"}]}`
	client := serve(
		t,
		version{subject: "money", number: 1, schema: money("NZD")},
		version{subject: "money", number: 2, schema: money("AUD")},
		version{subject: "invoice", number: 1, schema: holder("Invoice"), refs: moneyRef(1)},
		version{subject: "refund", number: 1, schema: holder("Refund"), refs: moneyRef(2)},
		version{subject: "payment", number: 1, schema: holder("Payment"), refs: moneyRef(1)},
		version{subject: "payment", number: 2, schema: holder("Payment"), refs: moneyRef(2)},
		version{subject: "order", number: 1, schema: order, refs: parts(1)},
		version{subject: "order", number: 2, schema: order, refs: parts(2)},
	)

	api := avro.Config{}.Freeze()
	total := map[string]any{"total": map[string]any{"amount": 250}}
	for number, currency := range map[int]string{1: "NZD", 2: "AUD"} {
		schema, err := client.GetSchemaByVersion(t.Context(), "order", number)
		require.NoError(t, err)
		data, err := api.Marshal(schema, map[string]any{"invoice": total, "refund": total, "payment": total})
		require.NoError(t, err)
		var got map[string]any
		require.NoError(t, avro.Config{}.Freeze().Unmarshal(schema, data, &got))
		assert.Equal(t, map[string]any{"total": map[string]any{"amount": 250, "currency": currency}}, got["payment"], "version %d", number)
	}
}
