package registry_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
	"github.com/iqhive/avro/v2/registry"
)

func TestClient_TypeOfAReferenceThatItsSchemaDoesNotUse(t *testing.T) {
	// Registries accept this: order names Money through line, which lists the
	// reference and does not use it.
	client := serve(
		t,
		version{subject: "money", number: 1, schema: `{"type":"record","name":"regtest.unused.Money","fields":[{"name":"amount","type":"long"}]}`},
		version{
			subject: "line", number: 1, refs: []registry.SchemaReference{ref("regtest.unused.Money", "money", 1)},
			schema: `{"type":"record","name":"regtest.unused.Line","fields":[{"name":"qty","type":"int"}]}`,
		},
		version{
			subject: "order", number: 1, refs: []registry.SchemaReference{ref("regtest.unused.Line", "line", 1)},
			schema: `{"type":"record","name":"regtest.unused.Order","fields":[
				{"name":"line","type":"regtest.unused.Line"},{"name":"total","type":"regtest.unused.Money"}]}`,
		},
	)

	got, err := client.GetSchema(t.Context(), 3)
	require.NoError(t, err)
	assert.Contains(t, got.String(), `{"name":"amount","type":"long"}`)
}

func TestClient_WhichReferenceATypeComesFrom(t *testing.T) {
	// Each registry's "order", which names Money, comes after what it
	// references. Those lead to two types of that name.
	money := func(field string) string {
		return `{"type":"record","name":"regtest.which.Money","fields":[{"name":"` + field + `","type":"long"}]}`
	}
	with := func(name, typ string) string {
		return `{"type":"record","name":"regtest.which.` + name + `","fields":[{"name":"money","type":` + typ + `}]}`
	}
	const named = `"regtest.which.Money"`
	toMoney := ref("regtest.which.Money", "money", 1)

	for name, stored := range map[string][]version{
		"a reference to the type, before one that defines it for itself": {
			{subject: "line", number: 1, schema: with("Line", money("other"))},
			{subject: "money", number: 1, schema: money("wanted")},
			{subject: "order", number: 1, schema: with("Order", named), refs: []registry.SchemaReference{ref("regtest.which.Line", "line", 1), toMoney}},
		},
		"one that defines the type for itself, before one that references it": {
			{subject: "money", number: 1, schema: money("other")},
			{subject: "wallet", number: 1, schema: with("Wallet", named), refs: []registry.SchemaReference{toMoney}},
			{subject: "line", number: 1, schema: with("Line", money("wanted"))},
			{subject: "order", number: 1, schema: with("Order", named), refs: []registry.SchemaReference{ref("regtest.which.Wallet", "wallet", 1), ref("regtest.which.Line", "line", 1)}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := serve(t, stored...).GetSchema(t.Context(), len(stored))
			require.NoError(t, err)
			assert.Contains(t, got.String(), `"name":"wanted"`)
		})
	}
}

func TestClient_WhatTwoVersionsOfATypeMayDifferIn(t *testing.T) {
	const name = `"name":"regtest.differ.Money"`
	money := func(record, field, typ string) string {
		return `{"type":"record",` + name + record + `,"fields":[{"name":"amount"` + field + `,"type":` + typ + `}]}`
	}
	decimal := func(precision, scale int) string {
		return fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, precision, scale)
	}
	for _, tc := range []struct {
		what  string
		other string
		alike bool
	}{
		{"docs", money(`,"doc":"d"`, `,"doc":"d"`, decimal(9, 2)), true},
		{"a default", money("", `,"default":"\u0001"`, decimal(9, 2)), true},
		{"aliases", money(`,"aliases":["Cash"]`, `,"aliases":["value"]`, decimal(9, 2)), true},
		{"a field's sort order", money("", `,"order":"descending"`, decimal(9, 2)), true},
		{"other properties", money(`,"x":1`, `,"x":1`, decimal(9, 2)), true},
		{"a logical type", money("", "", `"bytes"`), false},
		{"its precision", money("", "", decimal(12, 2)), false},
		{"its scale", money("", "", decimal(9, 4)), false},
	} {
		t.Run(tc.what, func(t *testing.T) {
			client := serve(
				t,
				version{subject: "money", number: 1, schema: money("", "", decimal(9, 2))},
				version{subject: "money", number: 2, schema: tc.other},
				version{
					subject: "line", number: 1, refs: []registry.SchemaReference{ref("regtest.differ.Money", "money", 1)},
					schema: `{"type":"record","name":"regtest.differ.Line","fields":[{"name":"price","type":"regtest.differ.Money"}]}`,
				},
				version{
					subject: "order", number: 1,
					refs: []registry.SchemaReference{ref("regtest.differ.Money", "money", 2), ref("regtest.differ.Line", "line", 1)},
					schema: `{"type":"record","name":"regtest.differ.Order","fields":[
						{"name":"total","type":"regtest.differ.Money"},{"name":"line","type":"regtest.differ.Line"}]}`,
				},
			)
			_, err := client.GetSchema(t.Context(), 4)
			if tc.alike {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, `duplicate name "regtest.differ.Money" with a different definition`)
		})
	}
}

func TestClient_ReferencesInACircle(t *testing.T) {
	client := serve(
		t,
		version{
			subject: "a", number: 1, refs: []registry.SchemaReference{ref("regtest.circle.B", "b", 1)},
			schema: `{"type":"record","name":"regtest.circle.A","fields":[{"name":"b","type":["null","regtest.circle.B"]}]}`,
		},
		version{
			subject: "b", number: 1, refs: []registry.SchemaReference{ref("regtest.circle.A", "a", 1)},
			schema: `{"type":"record","name":"regtest.circle.B","fields":[{"name":"a","type":["null","regtest.circle.A"]}]}`,
		},
	)

	for name, get := range waysToGet(t, client, "a", 1) {
		t.Run(name, func(t *testing.T) {
			_, err := get()
			assert.ErrorContains(t, err, "leads back to itself")
		})
	}
}

func TestClient_ReferencesWithoutEnd(t *testing.T) {
	// Every version of the subject references the next one.
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := requests.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"schema":     fmt.Sprintf(`{"type":"record","name":"regtest.endless.V%d","fields":[{"name":"next","type":"regtest.endless.V%d"}]}`, n, n+1),
			"references": []registry.SchemaReference{ref("regtest.endless.V"+strconv.Itoa(int(n+1)), "endless", int(n+1))},
		})
	}))
	t.Cleanup(srv.Close)
	client, err := registry.NewClient(srv.URL)
	require.NoError(t, err)

	_, err = client.GetSchemaByVersion(t.Context(), "endless", 1)
	require.EqualError(t, err, "references lead to more than 1000 schemas")
	assert.Equal(t, int32(1001), requests.Load(), "the schema itself and the 1000 it may lead to")
}

func TestClient_ReferenceToTheLatestVersion(t *testing.T) {
	// Version -1 of a subject is its newest, which must not be a deleted one:
	// the registry serves the first of these only when asked for those too.
	client := serve(
		t,
		version{subject: "money", number: -1, deleted: true, schema: `{"type":"record","name":"regtest.latest.Money","fields":[{"name":"cents","type":"long"}]}`},
		version{subject: "money", number: -1, schema: `{"type":"record","name":"regtest.latest.Money","fields":[{"name":"amount","type":"long"}]}`},
	)

	_, got, err := client.CreateSchema(
		t.Context(), "order",
		`{"type":"record","name":"regtest.latest.Order","fields":[{"name":"total","type":"regtest.latest.Money"}]}`,
		ref("regtest.latest.Money", "money", -1),
	)
	require.NoError(t, err)
	assert.Contains(t, got.String(), `{"name":"amount","type":"long"}`)
}

func TestClient_ReferenceNotFound(t *testing.T) {
	const order = `{"type":"record","name":"regtest.missing.Order","fields":[{"name":"total","type":"regtest.missing.Money"}]}`
	toMoney := ref("regtest.missing.Money", "money", 3)
	client := serve(t, version{subject: "order", number: 1, schema: order, refs: []registry.SchemaReference{toMoney}})

	_, err := client.GetSchema(t.Context(), 1)
	require.ErrorContains(t, err, `version 3 of subject "money"`)
	answer, ok := errors.AsType[registry.Error](err)
	require.True(t, ok, "the registry's own error is in it")
	assert.Equal(t, http.StatusNotFound, answer.StatusCode)

	// The registry has the schema, so its id comes with the error.
	id, _, err := client.CreateSchema(t.Context(), "order", order, toMoney)
	assert.Error(t, err)
	assert.Equal(t, 1, id)
}

func TestClient_SchemaCache(t *testing.T) {
	const (
		money = `{"type":"record","name":"regtest.cache.Money","fields":[{"name":"amount","type":"long"}]}`
		line  = `{"type":"record","name":"regtest.cache.Line","fields":[{"name":"price","type":"regtest.cache.Money"}]}`
		order = `{"type":"record","name":"regtest.cache.Order","fields":[{"name":"line","type":"regtest.cache.Line"}]}`
	)
	stored := []version{
		{subject: "line", number: 1, schema: line},
		{subject: "order", number: 1, schema: order, refs: []registry.SchemaReference{ref("regtest.cache.Line", "own-line", 1)}},
		{subject: "own-line", number: 1, schema: line, refs: []registry.SchemaReference{ref("regtest.cache.Money", "money", 1)}},
		{subject: "money", number: 1, schema: money},
	}
	avro.MustParse(money)

	t.Run("own", func(t *testing.T) {
		client := serve(t, stored...)
		_, err := client.GetSchema(t.Context(), 1)
		require.ErrorContains(t, err, "unknown type: regtest.cache.Money", "the application's type")
		assert.ErrorContains(t, err, "registry.WithSchemaCache", "the way to share it")

		// What the client has read itself serves a schema that lists no
		// references, as before.
		_, err = client.GetSchema(t.Context(), 4)
		require.NoError(t, err)
		_, err = client.GetSchema(t.Context(), 1)
		require.NoError(t, err)
		assert.Nil(t, avro.DefaultSchemaCache.Get("regtest.cache.Line"))
	})

	t.Run("shared", func(t *testing.T) {
		cache := &avro.SchemaCache{}
		_, err := avro.ParseWithCache(money, "", cache)
		require.NoError(t, err)
		client, err := registry.NewClient(startRegistry(t, stored...), registry.WithSchemaCache(cache))
		require.NoError(t, err)

		_, err = client.GetSchema(t.Context(), 1)
		require.NoError(t, err, "a schema can use a type of the cache")
		assert.NotNil(t, cache.Get("regtest.cache.Line"), "and adds its own")

		_, err = client.GetSchema(t.Context(), 2)
		require.NoError(t, err)
		assert.NotNil(t, cache.Get("regtest.cache.Order"), "as does one with references")
	})
}

func TestClient_ARefusedSchemaLeavesNoTypesBehind(t *testing.T) {
	url := startRegistry(
		t,
		version{subject: "money", number: 1, schema: `{"type":"record","name":"regtest.refused.Money","fields":[{"name":"amount","type":"long"}]}`},
		version{
			subject: "order", number: 1, refs: []registry.SchemaReference{ref("regtest.refused.Money", "money", 1)},
			schema: `{"type":"record","name":"regtest.refused.Order","fields":[
				{"name":"total","type":"regtest.refused.Money"},{"name":"other","type":"regtest.refused.Unknown"}]}`,
		},
	)
	cache := &avro.SchemaCache{}
	client, err := registry.NewClient(url, registry.WithSchemaCache(cache))
	require.NoError(t, err)

	_, err = client.GetSchema(t.Context(), 2)
	require.ErrorContains(t, err, "unknown type: regtest.refused.Unknown")
	assert.Nil(t, cache.Get("regtest.refused.Money"))
	assert.Nil(t, cache.Get("regtest.refused.Order"))
}
