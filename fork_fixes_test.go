package avro_test

// Regression tests for defects found in iqhive/avro after the fork from
// hamba/avro and iskorotkov/avro. Each test says what went wrong.

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iqhive/avro/v2"
)

// inChild runs fn in a fresh copy of the test binary and fails t unless that
// copy exits cleanly. A fault or a stack overflow ends the whole process and
// recover cannot catch it, so a test that would otherwise kill the test binary
// runs its body here instead. fn reports a wrong result by printing it and
// exiting non-zero.
func inChild(t *testing.T, fn func()) {
	t.Helper()
	const env = "AVRO_TEST_IN_CHILD"
	if os.Getenv(env) == t.Name() {
		fn()
		os.Exit(0)
	}
	//nolint:gosec // It runs this test binary again, with a pattern made from the test's own name.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1", "-test.timeout=5m")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		if len(out) > 4000 {
			out = out[:4000]
		}
		t.Fatalf("%s failed in a child process (%v):\n%s", t.Name(), err, out)
	}
}

// childFail prints a wrong result in a child process and ends it.
func childFail(msg string) {
	fmt.Println(msg)
	os.Exit(1)
}

// longs encodes vs as Avro longs, one after another.
func longs(vs ...int64) []byte {
	w := avro.NewWriter(nil, 0)
	for _, v := range vs {
		w.WriteLong(v)
	}
	return bytes.Clone(w.Buffer())
}

// noPanic runs fn and fails t if it panics.
func noPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("%s panicked: %v", what, r)
		}
	}()
	fn()
}

// A union decoded into a struct held by value, not through a pointer, was
// decoded as if the struct's first word were a pointer to the struct: the
// record went to a fresh allocation whose address was stored over the first
// field, and a non-zero first field was written through as an address. A null
// left whatever the struct held.
func TestFix_NullableUnionIntoStructValue(t *testing.T) {
	type inner struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	type outer struct {
		In inner `avro:"in"`
	}
	schema := avro.MustParse(`{"type":"record","name":"Outer","fields":[{"name":"in","type":["null",
		{"type":"record","name":"Inner","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}]}]}`)

	var got outer
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x54, 0x0a, 'h', 'e', 'l', 'l', 'o'}, &got))
	assert.Equal(t, inner{A: 42, B: "hello"}, got.In)

	got = outer{In: inner{B: "stale"}}
	require.NoError(t, avro.Unmarshal(schema, []byte{0x00}, &got))
	assert.Equal(t, inner{}, got.In, "a null into a struct value leaves its zero value")
}

// time.Time is a struct, so a timestamp under a nullable union decoded into a
// time.Time value took the same wrong path and came back as garbage.
func TestFix_NullableUnionIntoTimeValue(t *testing.T) {
	type rec struct {
		T time.Time `avro:"t"`
	}
	schema := avro.MustParse(`{"type":"record","name":"TimeRec","fields":[{"name":"t","type":["null",
		{"type":"long","logicalType":"timestamp-millis"}]}]}`)
	want := time.Date(2026, 11, 22, 1, 2, 3, 4e6, time.UTC)
	data := append([]byte{0x02}, longs(want.UnixMilli())...)

	var got rec
	require.NoError(t, avro.Unmarshal(schema, data, &got))
	assert.True(t, want.Equal(got.T), "got %v, want %v", got.T, want)
}

type valueUnion struct {
	Int *int
	Str *string
}

func (u *valueUnion) FromAny(payload any) error {
	switch v := payload.(type) {
	case int:
		u.Int = &v
	case string:
		u.Str = &v
	default:
		return fmt.Errorf("unexpected %T", payload)
	}
	return nil
}

func (u *valueUnion) ToAny() (any, error) {
	switch {
	case u.Int != nil:
		return u.Int, nil
	case u.Str != nil:
		return u.Str, nil
	}
	return nil, nil
}

// A UnionConverter held by value (its methods on the pointer) took the same
// path: the pointer to a fresh converter was stored over the value's first
// field, so Int pointed at a valueUnion.
func TestFix_UnionConverterHeldByValue(t *testing.T) {
	type rec struct {
		U valueUnion `avro:"u"`
	}
	schema := avro.MustParse(`{"type":"record","name":"ConvRec","fields":[{"name":"u","type":["null","int","string"]}]}`)

	var got rec
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x54}, &got))
	require.NotNil(t, got.U.Int)
	assert.Equal(t, 42, *got.U.Int)
	assert.Nil(t, got.U.Str)
}

// A decimal decoded into a big.Rat value stored a fresh *big.Rat over the
// value's first word, so the value read as 0 although the encoder had written
// it from the same type.
func TestFix_BytesDecimalIntoBigRatValue(t *testing.T) {
	type rec struct {
		D big.Rat `avro:"d"`
	}
	schema := avro.MustParse(`{"type":"record","name":"RatRec","fields":[{"name":"d",
		"type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}]}`)
	want := big.NewRat(12345, 100)
	data, err := avro.Marshal(schema, rec{D: *want})
	require.NoError(t, err)

	var got rec
	require.NoError(t, avro.Unmarshal(schema, data, &got))
	assert.Zero(t, got.D.Cmp(want), "got %s, want %s", got.D.FloatString(2), want.FloatString(2))
}

// An `any` reused across messages holds the *big.Rat the first decode put
// there, and the second decode went into that big.Rat's value: the same defect
// returned the first message's value for the second.
func TestFix_BytesDecimalIntoReusedAny(t *testing.T) {
	schema := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`)
	first, err := avro.Marshal(schema, big.NewRat(12345, 100))
	require.NoError(t, err)
	second, err := avro.Marshal(schema, big.NewRat(99999, 100))
	require.NoError(t, err)

	var got any
	require.NoError(t, avro.Unmarshal(schema, first, &got))
	require.NoError(t, avro.Unmarshal(schema, second, &got))
	r, ok := got.(*big.Rat)
	require.True(t, ok, "got %T", got)
	assert.Equal(t, "999.99", r.FloatString(2))
}

// A null decoded into a reused slice under a nullable union cleared the
// slice's data pointer and kept its length and capacity, so indexing the slice
// faulted, and with a long enough slice read and wrote program memory.
func TestFix_NullIntoReusedSlice(t *testing.T) {
	longsSchema := avro.MustParse(`["null",{"type":"array","items":"long"}]`)
	list := []int64{1, 2, 3}
	require.NoError(t, avro.Unmarshal(longsSchema, []byte{0x00}, &list))
	// Only the header is checked: with the defect, touching an element faults.
	if len(list) != 0 || cap(list) != 0 {
		t.Errorf("after a null the []int64 has len %d and cap %d, want an empty slice", len(list), cap(list))
	}

	bytesSchema := avro.MustParse(`["null","bytes"]`)
	b := []byte("abc")
	require.NoError(t, avro.Unmarshal(bytesSchema, []byte{0x00}, &b))
	if len(b) != 0 || cap(b) != 0 {
		t.Errorf("after a null the []byte has len %d and cap %d, want an empty slice", len(b), cap(b))
	}
}

// An empty array decoded into a reused slice left the slice as it was, so the
// message read as the previous message's list.
func TestFix_EmptyArrayIntoReusedSlice(t *testing.T) {
	type item struct {
		A int `avro:"a"`
	}
	scalar := avro.MustParse(`{"type":"array","items":"long"}`)
	list := []int64{1, 2, 3}
	require.NoError(t, avro.Unmarshal(scalar, []byte{0x00}, &list))
	assert.Empty(t, list)

	records := avro.MustParse(`{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"a","type":"int"}]}}`)
	items := []item{{A: 1}, {A: 2}}
	require.NoError(t, avro.Unmarshal(records, []byte{0x00}, &items))
	assert.Empty(t, items)
}

type selfPointer *selfPointer

// A Go type defined as a pointer to itself sent codec construction into
// endless recursion: a fatal stack overflow, on every call, that recover
// cannot catch.
func TestFix_PointerTypeThatPointsToItself(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		schema := avro.MustParse(`{"type":"record","name":"Self","fields":[]}`)
		var p selfPointer
		if err := avro.Unmarshal(schema, []byte{}, &p); err == nil {
			childFail("Unmarshal into `type P *P` returned no error")
		}
		if _, err := avro.Marshal(schema, p); err == nil {
			childFail("Marshal of `type P *P` returned no error")
		}
	})
}

type zeroSize struct{}

var zeroSizeSink *zeroSize

// A union decoded into `any` through a registered pointer type decoded into
// the pointed-to type's own storage as if it were a pointer slot. That stored
// a pointer where the garbage collector does not look for one, and for a
// zero-size type it wrote over the word every zero-size allocation shares.
func TestFix_ResolvedUnionOfRegisteredPointerType(t *testing.T) {
	cfg := avro.Config{}.Freeze()
	cfg.Register("fixes.Empty", &zeroSize{})
	schema := avro.MustParse(`["null",{"type":"record","name":"fixes.Empty","fields":[]}]`)

	var got any
	require.NoError(t, cfg.Unmarshal(schema, []byte{0x02}, &got))
	assert.IsType(t, &zeroSize{}, got)

	// Every zero-size allocation is the address of one runtime word.
	zeroSizeSink = new(zeroSize)
	word := (*uintptr)(unsafe.Pointer(zeroSizeSink))
	if *word != 0 {
		*word = 0 // Put it back for the rest of the tests.
		t.Error("decoding wrote over the word that every zero-size allocation shares")
	}
}

type wideNotRat struct {
	A [8]int64
}

// The encoder chose the decimal codec for any struct under a bytes decimal
// schema (an operator-precedence slip), so a struct that is not a big.Rat was
// read as one, past its end for smaller types; and a big.Rat under a schema
// that is not a decimal panicked.
func TestFix_EncodeStructUnderBytesDecimal(t *testing.T) {
	decimal := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`)
	noPanic(t, "Marshal of a struct that is not a big.Rat", func() {
		_, err := avro.Marshal(decimal, wideNotRat{})
		assert.Error(t, err, "a struct that is not a big.Rat cannot be encoded as a decimal")
	})
	noPanic(t, "Marshal of a big.Rat as a long", func() {
		_, err := avro.Marshal(avro.MustParse(`"long"`), *big.NewRat(1, 2))
		assert.Error(t, err)
	})
}

// Encoding a decimal with more fractional digits than its scale truncated a
// positive value toward zero but rounded a negative one away from it (big.Int
// Div is Euclidean): 1.239 became 1.23 and -1.239 became -1.24.
func TestFix_DecimalTruncatesNegativeValuesTowardZero(t *testing.T) {
	for _, s := range []string{
		`{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`,
		`{"type":"fixed","name":"fixes.dec8","size":8,"logicalType":"decimal","precision":9,"scale":2}`,
	} {
		schema := avro.MustParse(s)
		for _, tc := range []struct{ in, want string }{{"1.239", "1.23"}, {"-1.239", "-1.23"}} {
			in, _ := new(big.Rat).SetString(tc.in)
			data, err := avro.Marshal(schema, in)
			require.NoError(t, err)
			var got *big.Rat
			require.NoError(t, avro.Unmarshal(schema, data, &got))
			assert.Equal(t, tc.want, got.FloatString(2), "%s under %s", tc.in, s)
		}
	}
}

// A date before 1970 with a time of day was encoded as the day after:
// integer division truncates toward zero, and days before the epoch need the
// floor.
func TestFix_DateBefore1970WithTimeOfDay(t *testing.T) {
	schema := avro.MustParse(`{"type":"int","logicalType":"date"}`)
	data, err := avro.Marshal(schema, time.Date(1969, 7, 20, 20, 17, 0, 0, time.UTC))
	require.NoError(t, err)
	var got time.Time
	require.NoError(t, avro.Unmarshal(schema, data, &got))
	assert.Equal(t, time.Date(1969, 7, 20, 0, 0, 0, 0, time.UTC), got)
}

// Values that do not fit the Go type they were decoded into were silently
// wrapped: an Avro int 300 decoded into an int8 read as 44, and -1 into a
// uint16 as 65535.
func TestFix_DecodeIntegerOutOfRangeForGoType(t *testing.T) {
	intSchema := avro.MustParse(`"int"`)
	longSchema := avro.MustParse(`"long"`)
	ints := avro.MustParse(`{"type":"array","items":"int"}`)
	longArray := avro.MustParse(`{"type":"array","items":"long"}`)
	resolved, err := avro.NewSchemaCompatibility().Resolve(longSchema, intSchema)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		schema avro.Schema
		data   []byte
		v      any
	}{
		{"int 300 into int8", intSchema, longs(300), new(int8)},
		{"int -1 into uint8", intSchema, longs(-1), new(uint8)},
		{"int 70000 into int16", intSchema, longs(70000), new(int16)},
		{"int -1 into uint16", intSchema, longs(-1), new(uint16)},
		{"long 1<<33 into uint32", longSchema, longs(1 << 33), new(uint32)},
		{"long -1 into uint32", longSchema, longs(-1), new(uint32)},
		{"int -1 promoted to long into uint32", resolved, longs(-1), new(uint32)},
		{"array of int 300 into []int8", ints, longs(1, 300, 0), new([]int8)},
		{"array of int -1 into []uint", ints, longs(1, -1, 0), new([]uint)},
		{"array of int -1 into []uint16", ints, longs(1, -1, 0), new([]uint16)},
		{"array of long 1<<40 into []int32", longArray, longs(1, 1<<40, 0), new([]int32)},
		{"array of long -1 into []uint32", longArray, longs(1, -1, 0), new([]uint32)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := avro.Unmarshal(tc.schema, tc.data, tc.v)
			assert.Error(t, err, "decoded as %v", reflect.ValueOf(tc.v).Elem().Interface())
		})
	}
}

// A Go int or uint beyond the int32 range encoded as an Avro int was
// silently truncated.
func TestFix_EncodeIntegerOutOfRangeForAvroInt(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("int is 32 bits here, so every int fits")
	}
	intSchema := avro.MustParse(`"int"`)
	ints := avro.MustParse(`{"type":"array","items":"int"}`)
	// Variables, not constants: the constants would not compile where int is
	// 32 bits.
	large, wide := int64(3_000_000_000), uint64(1<<40)
	for _, tc := range []struct {
		name   string
		schema avro.Schema
		v      any
	}{
		{"int 3e9", intSchema, int(large)},
		{"int -3e9", intSchema, int(-large)},
		{"[]int{3e9}", ints, []int{int(large)}},
		{"[]uint{1<<40}", ints, []uint{uint(wide)}},
		{"[]uint{MaxUint}", ints, []uint{math.MaxUint}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := avro.Marshal(tc.schema, tc.v)
			assert.Error(t, err, "encoded as % x", b)
		})
	}
}

// The reader handed out byte slices and strings carved from one shared slab,
// each with the rest of the slab as spare capacity, so appending to a decoded
// []byte overwrote the values decoded after it, strings included.
func TestFix_DecodedBytesDoNotShareCapacity(t *testing.T) {
	type rec struct {
		A []byte `avro:"a"`
		B string `avro:"b"`
		C []byte `avro:"c"`
	}
	schema := avro.MustParse(`{"type":"record","name":"Slab","fields":[{"name":"a","type":"bytes"},
		{"name":"b","type":"string"},{"name":"c","type":"bytes"}]}`)
	data, err := avro.Marshal(schema, rec{A: []byte("x"), B: "yz", C: []byte("w")})
	require.NoError(t, err)

	var got rec
	require.NoError(t, avro.Unmarshal(schema, data, &got))
	got.A = append(got.A, 'Q', 'Q', 'Q')
	assert.Equal(t, "yz", got.B)
	assert.Equal(t, []byte("w"), got.C)

	var generic any
	require.NoError(t, avro.Unmarshal(schema, data, &generic))
	m := generic.(map[string]any)
	a := m["a"].([]byte)
	_ = append(a, 'Q', 'Q', 'Q')
	assert.Equal(t, "yz", m["b"])
	assert.Equal(t, []byte("w"), m["c"])
}

// allocatedBy returns roughly how many bytes fn allocated.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// An array or map block count was trusted for the allocation before a single
// element was read, so a few bytes claiming millions of elements made the
// decoder allocate hundreds of megabytes (or exhaust memory) for data that was
// not there.
func TestFix_BlockCountDoesNotDriveAllocation(t *testing.T) {
	const limit = 32 << 20
	for _, tc := range []struct {
		name   string
		schema string
		data   []byte
		v      func() any
	}{
		{"[]int64", `{"type":"array","items":"long"}`, longs(1<<26, 1), func() any { return new([]int64) }},
		{
			"[]record", `{"type":"array","items":{"type":"record","name":"AllocItem","fields":[{"name":"a","type":"long"}]}}`,
			longs(1<<24, 1), func() any {
				type item struct {
					A int64 `avro:"a"`
				}
				return new([]item)
			},
		},
		{
			"map[string]int64", `{"type":"map","values":"long"}`, append(longs(1<<22), 0x02, 'k', 0x02),
			func() any { return new(map[string]int64) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := avro.MustParse(tc.schema)
			var err error
			n := allocatedBy(func() { err = avro.Unmarshal(schema, tc.data, tc.v()) })
			assert.Error(t, err, "the data ends after one element")
			assert.Less(t, n, uint64(limit), "decoding %d bytes allocated %d MiB", len(tc.data), n>>20)
		})
	}
}

var countingKeyCalls int

type countingKey struct{ s string }

func (k *countingKey) UnmarshalText(b []byte) error {
	countingKeyCalls++
	k.s = string(b)
	return nil
}

// The decoder of a map whose keys are TextUnmarshalers did not stop at an
// error, so a block count of a million followed by nothing ran the key
// decoder a million times over the exhausted input.
func TestFix_MapWithTextUnmarshalerKeysStopsAtError(t *testing.T) {
	schema := avro.MustParse(`{"type":"map","values":"long"}`)
	countingKeyCalls = 0
	var got map[*countingKey]int64
	err := avro.Unmarshal(schema, longs(1<<20), &got)
	assert.Error(t, err)
	assert.LessOrEqual(t, countingKeyCalls, 1)
}

// Encoding a struct that lacks a field whose type is a union of three or more
// types with a null default panicked (a nil type reached encoder selection).
func TestFix_EncodeMissingFieldWithNullDefaultInWideUnion(t *testing.T) {
	type rec struct {
		A int `avro:"a"`
	}
	schema := avro.MustParse(`{"type":"record","name":"WideDef","fields":[{"name":"a","type":"int"},
		{"name":"u","type":["null","int","string"],"default":null}]}`)
	noPanic(t, "Marshal", func() {
		data, err := avro.Marshal(schema, rec{A: 1})
		require.NoError(t, err)
		assert.Equal(t, []byte{0x02, 0x00}, data)
	})
}

// Encoding a map record that lacks a field whose union default is a named
// type looked the union branch up by its type ("record") instead of its name.
func TestFix_EncodeMapRecordWithNamedUnionDefault(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"MapDef","fields":[{"name":"a","type":"int"},
		{"name":"u","type":[{"type":"record","name":"MapDefIn","fields":[{"name":"x","type":"int"}]},"null"],"default":{"x":5}}]}`)
	data, err := avro.Marshal(schema, map[string]any{"a": 1})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x00, 0x0a}, data)
}

// Encoders were cached under a schema identity that leaves out field
// defaults, so after encoding with one schema, encoding with a schema that
// differs only in a default wrote the first schema's default.
func TestFix_EncoderCacheKeepsSchemasWithDifferentDefaultsApart(t *testing.T) {
	type rec struct {
		A int `avro:"a"`
	}
	one := avro.MustParse(`{"type":"record","name":"fixes.CacheDef","fields":[{"name":"a","type":"int"},{"name":"x","type":"int","default":1}]}`)
	two := avro.MustParse(`{"type":"record","name":"fixes.CacheDef","fields":[{"name":"a","type":"int"},{"name":"x","type":"int","default":2}]}`)

	data, err := avro.Marshal(one, rec{A: 1})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x02}, data)
	data, err = avro.Marshal(two, rec{A: 1})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x04}, data)

	// The same through a union, whose own identity is built from its types.
	unionOne := avro.MustParse(`["null",{"type":"record","name":"fixes.CacheDefU","fields":[{"name":"a","type":"int"},{"name":"x","type":"int","default":1}]}]`)
	unionTwo := avro.MustParse(`["null",{"type":"record","name":"fixes.CacheDefU","fields":[{"name":"a","type":"int"},{"name":"x","type":"int","default":2}]}]`)
	data, err = avro.Marshal(unionOne, &rec{A: 1})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x02, 0x02}, data)
	data, err = avro.Marshal(unionTwo, &rec{A: 1})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02, 0x02, 0x04}, data)
}

// Unmarshal into a nil interface panicked.
func TestFix_UnmarshalIntoNil(t *testing.T) {
	noPanic(t, "Unmarshal into nil", func() {
		assert.Error(t, avro.Unmarshal(avro.MustParse(`"int"`), []byte{0x02}, nil))
	})
}

// A null decoded into a reused UnionConverter pointer left the converter
// holding the previous message's value.
func TestFix_NullIntoReusedUnionConverter(t *testing.T) {
	schema := avro.MustParse(`["null","int","string"]`)
	var got *valueUnion
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x54}, &got))
	require.NoError(t, avro.Unmarshal(schema, []byte{0x00}, &got))
	assert.Nil(t, got)
}

// A union decoded into a reused map[string]any added its branch to whatever
// the map held, so the map named two branches (which the encoder then
// refuses), and a null left the previous branch in place.
func TestFix_UnionIntoReusedMap(t *testing.T) {
	schema := avro.MustParse(`["null","int","string"]`)
	got := map[string]any{}
	require.NoError(t, avro.Unmarshal(schema, []byte{0x04, 0x02, 'x'}, &got))
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x54}, &got))
	assert.Equal(t, map[string]any{"int": 42}, got)
	require.NoError(t, avro.Unmarshal(schema, []byte{0x00}, &got))
	assert.Empty(t, got)
}

// A reused map decoded the value of a key it already held into the value held
// there, where hamba/avro decoded every value into a new one: a nested map
// took the new entries beside the old ones, a field the schema does not name
// kept its value, a slice or a pointer the caller kept was written over, an
// any holding the *big.Rat of a fixed decimal was refused and one of a bytes
// decimal was overwritten, and an any holding its own address sent the
// decoder round until the stack overflowed.
func TestFix_ReusedMapDecodesEachValueAfresh(t *testing.T) {
	type item struct {
		A    int `avro:"a"`
		Note string
	}
	items := avro.MustParse(`{"type":"map","values":{"type":"record","name":"Item","fields":[{"name":"a","type":"int"}]}}`)
	itemBody := []byte{0x02, 0x02, 'k', 0x04, 0x00} // {"k": {"a": 2}}

	t.Run("nested map", func(t *testing.T) {
		schema := avro.MustParse(`{"type":"map","values":{"type":"map","values":"string"}}`)
		first, err := avro.Marshal(schema, map[string]map[string]string{"a": {"x": "1"}})
		require.NoError(t, err)
		second, err := avro.Marshal(schema, map[string]map[string]string{"a": {"y": "2"}})
		require.NoError(t, err)
		var got map[string]map[string]string
		require.NoError(t, avro.Unmarshal(schema, first, &got))
		require.NoError(t, avro.Unmarshal(schema, second, &got))
		assert.Equal(t, map[string]map[string]string{"a": {"y": "2"}}, got)
	})
	t.Run("record with a field the schema does not name", func(t *testing.T) {
		got := map[string]item{"k": {A: 1, Note: "old"}}
		require.NoError(t, avro.Unmarshal(items, itemBody, &got))
		assert.Equal(t, map[string]item{"k": {A: 2}}, got)
	})
	t.Run("pointer", func(t *testing.T) {
		kept := &item{A: 1, Note: "old"}
		got := map[string]*item{"k": kept}
		require.NoError(t, avro.Unmarshal(items, itemBody, &got))
		assert.Equal(t, &item{A: 2}, got["k"])
		assert.Equal(t, &item{A: 1, Note: "old"}, kept, "the item the map held was written")
	})
	t.Run("slice", func(t *testing.T) {
		schema := avro.MustParse(`{"type":"map","values":{"type":"array","items":"long"}}`)
		kept := []int64{1, 2}
		got := map[string][]int64{"k": kept}
		require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x02, 'k', 0x02, 0x12, 0x00, 0x00}, &got)) // {"k": [9]}
		assert.Equal(t, map[string][]int64{"k": {9}}, got)
		assert.Equal(t, []int64{1, 2}, kept, "the slice the map held was written")
	})
	for _, dec := range []string{
		`{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`,
		`{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":10,"scale":2}`,
	} {
		t.Run("any holding a decimal "+string(avro.MustParse(dec).Type()), func(t *testing.T) {
			schema := avro.MustParse(`{"type":"map","values":` + dec + `}`)
			first, err := avro.Marshal(schema, map[string]*big.Rat{"a": big.NewRat(12345, 100)})
			require.NoError(t, err)
			second, err := avro.Marshal(schema, map[string]*big.Rat{"a": big.NewRat(-67890, 100)})
			require.NoError(t, err)
			var got map[string]any
			require.NoError(t, avro.Unmarshal(schema, first, &got))
			held, ok := got["a"].(*big.Rat)
			require.True(t, ok, "got %T", got["a"])
			require.NoError(t, avro.Unmarshal(schema, second, &got))
			r, ok := got["a"].(*big.Rat)
			require.True(t, ok, "got %T", got["a"])
			assert.Equal(t, "-678.90", r.FloatString(2))
			assert.Equal(t, "123.45", held.FloatString(2), "the *big.Rat the map held was written")
		})
	}
	t.Run("any holding its own address", func(t *testing.T) {
		inChild(t, func() {
			debug.SetMaxStack(16 << 20)
			schema := avro.MustParse(`{"type":"map","values":"long"}`)
			var x any
			x = &x
			got := map[string]any{"k": &x}
			if err := avro.Unmarshal(schema, []byte{0x02, 0x02, 'k', 0x0e, 0x00}, &got); err != nil { // {"k": 7}
				childFail(fmt.Sprintf("Unmarshal: %v", err))
			}
			if got["k"] != int64(7) {
				childFail(fmt.Sprintf("got[k] = %#v, want int64(7)", got["k"]))
			}
		})
	})
}

// Skipping a field of type null (one the Go type does not have) failed with
// "schema type null is unsupported".
func TestFix_SkipNullField(t *testing.T) {
	type rec struct {
		A int `avro:"a"`
		B int `avro:"b"`
	}
	schema := avro.MustParse(`{"type":"record","name":"SkipNull","fields":[{"name":"a","type":"int"},
		{"name":"n","type":"null"},{"name":"b","type":"int"}]}`)
	var got rec
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x04}, &got))
	assert.Equal(t, rec{A: 1, B: 2}, got)
}

// Skipping an int or long accepted a varint longer than the type allows,
// which reading it rejects, and carried on from the wrong place.
func TestFix_SkipRejectsOverlongVarint(t *testing.T) {
	type rec struct {
		B int `avro:"b"`
	}
	for typ, size := range map[string]int{"int": 5, "long": 10} {
		schema := avro.MustParse(`{"type":"record","name":"Overlong` + typ + `","fields":[{"name":"a","type":"` + typ + `"},{"name":"b","type":"int"}]}`)
		// size continuation bytes, one more than the type allows, then b = 1.
		data := append(bytes.Repeat([]byte{0xff}, size), 0x02)
		var got rec
		assert.Error(t, avro.Unmarshal(schema, data, &got), "skipping an overlong %s", typ)
	}
}

// Decoding deeply nested data for a recursive schema recursed once per level
// with no limit: about a megabyte of input overflowed the goroutine stack, a
// fatal error that recover cannot catch.
func TestFix_DeeplyNestedRecursiveData(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		schema := avro.MustParse(`{"type":"record","name":"fixes.Node","fields":[{"name":"next","type":["null","fixes.Node"]}]}`)
		data := append(bytes.Repeat([]byte{0x02}, 1_000_000), 0x00)

		type node struct {
			Next *node `avro:"next"`
		}
		var n node
		if err := avro.Unmarshal(schema, data, &n); err == nil {
			childFail("decoding into a struct returned no error")
		}
		var generic any
		if err := avro.Unmarshal(schema, data, &generic); err == nil {
			childFail("decoding into any returned no error")
		}
		type nothing struct{}
		if err := avro.Unmarshal(schema, data, &nothing{}); err == nil {
			childFail("skipping returned no error")
		}
		r := avro.NewReader(bytes.NewReader(data), 1024)
		if r.ReadNext(schema); r.Error == nil {
			childFail("ReadNext returned no error")
		}
	})
}

type cyclicNode struct {
	Next *cyclicNode `avro:"next"`
}

// Encoding a Go value that refers to itself recursed for ever, the same
// fatal stack overflow.
func TestFix_EncodeCyclicValue(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		schema := avro.MustParse(`{"type":"record","name":"fixes.Cyclic","fields":[{"name":"next","type":["null","fixes.Cyclic"]}]}`)
		n := &cyclicNode{}
		n.Next = n
		if _, err := avro.Marshal(schema, n); err == nil {
			childFail("encoding a cyclic value returned no error")
		}
	})
}

// The largest decimal precision a fixed type can hold was worked out for an
// unsigned value, one digit too many for some sizes (a 3-byte fixed accepted
// precision 7, whose negative values then encoded as positive ones), and for
// 128 bytes or more it overflowed to infinity, which converted to an int
// differently on each platform and dropped the logical type on amd64.
func TestFix_FixedDecimalPrecisionFitsSignedSize(t *testing.T) {
	logical := func(s string) avro.LogicalSchema {
		return avro.MustParse(s).(*avro.FixedSchema).Logical()
	}
	assert.Nil(t, logical(`{"type":"fixed","name":"fixes.f3p7","size":3,"logicalType":"decimal","precision":7}`),
		"7 digits do not fit 3 signed bytes")
	assert.NotNil(t, logical(`{"type":"fixed","name":"fixes.f3p6","size":3,"logicalType":"decimal","precision":6}`))
	assert.NotNil(t, logical(`{"type":"fixed","name":"fixes.f200","size":200,"logicalType":"decimal","precision":10}`))
}

// The fixed-to-uint64 codec used its own struct, shared by every goroutine
// using the cached codec, as its scratch buffer, so concurrent decodes raced
// and returned each other's values.
func TestFix_FixedUint64Concurrently(t *testing.T) {
	schema := avro.MustParse(`{"type":"fixed","name":"fixes.u64","size":8}`)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var wrong int
	for g := range 8 {
		wg.Go(func() {
			for i := range 2000 {
				want := uint64(g)<<32 | uint64(i)
				data := binary.BigEndian.AppendUint64(nil, want)
				var got uint64
				if err := avro.Unmarshal(schema, data, &got); err != nil || got != want {
					mu.Lock()
					wrong++
					mu.Unlock()
				}
				data, err := avro.Marshal(schema, want)
				if err != nil || binary.BigEndian.Uint64(data) != want {
					mu.Lock()
					wrong++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	assert.Zero(t, wrong, "concurrent fixed uint64 decodes and encodes returned wrong values")
}

// A nil *big.Rat under a decimal schema panicked on encode.
func TestFix_EncodeNilBigRat(t *testing.T) {
	type rec struct {
		D *big.Rat `avro:"d"`
	}
	for _, typ := range []string{
		`{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
		`{"type":"fixed","name":"fixes.nilrat","size":4,"logicalType":"decimal","precision":4,"scale":2}`,
	} {
		schema := avro.MustParse(`{"type":"record","name":"NilRat","fields":[{"name":"d","type":` + typ + `}]}`)
		noPanic(t, "Marshal of a nil *big.Rat", func() {
			_, err := avro.Marshal(schema, rec{})
			assert.Error(t, err)
		})
	}
}

// When a reader field took its default (the writer did not have it), an error
// decoding that default was dropped, so a field of the wrong Go type was left
// at its zero value with no error, where the same field present in the data
// is an error.
func TestFix_DefaultDecodeErrorIsReported(t *testing.T) {
	writer := avro.MustParse(`{"type":"record","name":"fixes.Def","fields":[{"name":"a","type":"int"}]}`)
	reader := avro.MustParse(`{"type":"record","name":"fixes.Def","fields":[{"name":"a","type":"int"},
		{"name":"s","type":"string","default":"x"}]}`)
	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)

	type rec struct {
		A int `avro:"a"`
		S int `avro:"s"`
	}
	var got rec
	assert.Error(t, avro.Unmarshal(resolved, []byte{0x02}, &got), "an int cannot hold the string default")
}

// A type converter on a nullable union returning a value of another type had
// that value's memory stored as the target type, unchecked.
func TestFix_UnionTypeConverterResultIsChecked(t *testing.T) {
	cfg := avro.Config{}.Freeze()
	cfg.RegisterTypeConverters(avro.TypeConversionFuncs{
		AvroType: avro.Union,
		DecoderTypeConversion: func(any, avro.Schema) (any, error) {
			return "not the target type", nil
		},
	})

	var p *int64
	assert.Error(t, cfg.Unmarshal(avro.MustParse(`["null","long"]`), []byte{0x02, 0x54}, &p))
	var b []byte
	assert.Error(t, cfg.Unmarshal(avro.MustParse(`["null","bytes"]`), []byte{0x02, 0x02, 'x'}, &b))
}

// Data that ends before the value does was accepted: Unmarshal treated
// running out of input as success, and skipping a field past the end did
// too, so a truncated message decoded with zero values and no error.
func TestFix_TruncatedInputIsAnError(t *testing.T) {
	record := avro.MustParse(`{"type":"record","name":"fixes.Trunc","fields":[{"name":"a","type":"int"},{"name":"b","type":"long"}]}`)
	type rec struct {
		A int32 `avro:"a"`
		B int64 `avro:"b"`
	}
	type onlyA struct {
		A int32 `avro:"a"`
	}
	withString := avro.MustParse(`{"type":"record","name":"fixes.TruncS","fields":[{"name":"a","type":"int"},{"name":"s","type":"string"}]}`)
	withFixed := avro.MustParse(`{"type":"record","name":"fixes.TruncF","fields":[{"name":"a","type":"int"},
		{"name":"f","type":{"type":"fixed","name":"fixes.f8","size":8}}]}`)

	for _, tc := range []struct {
		name   string
		schema avro.Schema
		data   []byte
		v      func() any
	}{
		{"record missing its last long", record, []byte{0x02}, func() any { return &rec{} }},
		{"record with half its last long", record, []byte{0x02, 0x80}, func() any { return &rec{} }},
		{"record missing its last long, into any", record, []byte{0x02}, func() any { return new(any) }},
		{"array of three holding two", avro.MustParse(`{"type":"array","items":"long"}`), longs(3, 1, 2), func() any { return new([]int64) }},
		{"map missing its value", avro.MustParse(`{"type":"map","values":"long"}`), []byte{0x02, 0x02, 'k'}, func() any { return new(map[string]int64) }},
		{"skipped string past the end", withString, []byte{0x02, 0x0a, 'a', 'b'}, func() any { return &onlyA{} }},
		{"skipped fixed past the end", withFixed, []byte{0x02, 1, 2}, func() any { return &onlyA{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Error(t, avro.Unmarshal(tc.schema, tc.data, tc.v()), "Unmarshal")
			dec := avro.NewDecoderForSchema(tc.schema, bytes.NewReader(tc.data))
			err := dec.Decode(tc.v())
			assert.Error(t, err, "Decoder.Decode")
			assert.NotErrorIs(t, err, io.EOF, "a value cut short is not the end of the stream")
		})
	}
}

// Resolving a reader schema against a writer schema recursed for ever when
// they had a record that refers to itself: a fatal stack overflow.
func TestFix_ResolveRecursiveSchema(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		writer := avro.MustParse(`{"type":"record","name":"fixes.RNode","fields":[{"name":"v","type":"int"},
			{"name":"next","type":["null","fixes.RNode"]}]}`)
		reader := avro.MustParse(`{"type":"record","name":"fixes.RNode","fields":[{"name":"v","type":"long"},
			{"name":"w","type":"string","default":"d"},{"name":"next","type":["null","fixes.RNode"]}]}`)
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
		if err != nil {
			childFail("Resolve: " + err.Error())
		}

		type wnode struct {
			V    int32  `avro:"v"`
			Next *wnode `avro:"next"`
		}
		data, err := avro.Marshal(writer, wnode{V: 1, Next: &wnode{V: 2}})
		if err != nil {
			childFail("Marshal: " + err.Error())
		}
		type rnode struct {
			V    int64  `avro:"v"`
			W    string `avro:"w"`
			Next *rnode `avro:"next"`
		}
		var got rnode
		if err := avro.Unmarshal(resolved, data, &got); err != nil {
			childFail("Unmarshal: " + err.Error())
		}
		if got.V != 1 || got.W != "d" || got.Next == nil || got.Next.V != 2 || got.Next.W != "d" || got.Next.Next != nil {
			childFail(fmt.Sprintf("decoded %+v, next %+v", got, got.Next))
		}
	})
}

// An int varint's fifth byte carries the top 4 bits and a long's tenth byte
// the top bit, but the readers kept whatever bits fitted and dropped the rest,
// so a malformed value read as a different, valid one. ReadNext, which read a
// union's branch as a long, refused such a branch number while the decoders,
// which read it as an int, took the wrapped one.
func TestFix_VarintBeyondItsTypeIsAnError(t *testing.T) {
	union := avro.MustParse(`["null","int","string"]`)
	for _, tc := range []struct {
		name   string
		schema avro.Schema
		data   []byte
		v      any
	}{
		{"int with bits past 32", avro.MustParse(`"int"`), []byte{0xff, 0xff, 0xff, 0xff, 0x7f}, new(int32)},
		{"long with bits past 64", avro.MustParse(`"long"`), append(bytes.Repeat([]byte{0xff}, 9), 0x7f), new(int64)},
		{
			"array of int with bits past 32", avro.MustParse(`{"type":"array","items":"int"}`),
			[]byte{0x02, 0xff, 0xff, 0xff, 0xff, 0x7f, 0x00},
			new([]int32),
		},
		// Branch 1 plus 2^32: 1 once the high bits are dropped.
		{"union branch past 32 bits", union, []byte{0x82, 0x80, 0x80, 0x80, 0x20, 0x54}, new(any)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Error(t, avro.Unmarshal(tc.schema, tc.data, tc.v), "Unmarshal")
			r := avro.NewReader(nil, 0).Reset(tc.data)
			r.ReadNext(tc.schema)
			assert.Error(t, r.Error, "ReadNext")
		})
	}
}

// A fixed schema could declare any size, and the library allocated that many
// bytes: decoding a fixed into `any` made the whole array before a single
// byte of data was read, and parsing a fixed field with a default made it at
// schema-parse time. A sixty-byte schema from an untrusted OCF header or
// schema registry could demand a terabyte. Fixed sizes are now capped.
func TestFix_FixedSizeIsCapped(t *testing.T) {
	const max = 1 << 24

	_, err := avro.NewFixedSchema("F", "", max+1, nil)
	require.Error(t, err)
	assert.ErrorContains(t, err, "greater than the maximum")

	fixed, err := avro.NewFixedSchema("F", "", max, nil)
	require.NoError(t, err)
	assert.Equal(t, max, fixed.Size())

	for _, tc := range []struct {
		schema string
		want   string
	}{
		{`{"type":"fixed","name":"F","size":68719476736}`, "greater than the maximum"},
		{`{"type":"fixed","name":"F","size":4294967296}`, "greater than the maximum"},
		{`{"type":"fixed","name":"F","size":4294967312}`, "greater than the maximum"},
		{`{"type":"fixed","name":"F","size":1.5}`, "must be an integer"},
		{`{"type":"record","name":"R","fields":[{"name":"f",
			"type":{"type":"fixed","name":"F","size":1099511627776},"default":""}]}`, "greater than the maximum"},
	} {
		_, err := avro.Parse(tc.schema)
		require.Error(t, err, "%s", tc.schema)
		assert.ErrorContains(t, err, tc.want, "%s", tc.schema)
	}

	// A fixed still decodes into `any`.
	small := avro.MustParse(`{"type":"fixed","name":"F","size":4}`)
	var got any
	require.NoError(t, avro.Unmarshal(small, []byte{0xde, 0xad, 0xbe, 0xef}, &got))
	assert.Equal(t, [4]byte{0xde, 0xad, 0xbe, 0xef}, got)
}

// A bytes.decimal could declare any precision, and with it any scale, and
// decoding a value computed 10^scale from scratch: a schema from an
// untrusted OCF header or schema registry with scale 999999999 spent
// unbounded time and memory on every value decoded. Such a decimal is now
// refused the way an invalid one always was, and the schema falls back to
// plain bytes.
func TestFix_BytesDecimalPrecisionIsCapped(t *testing.T) {
	schema := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":999999999,"scale":999999998}`)

	// The logical type is dropped, so the value decodes as plain bytes.
	var got any
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0xff}, &got))
	assert.Equal(t, []byte{0xff}, got)

	// The same holds for a fixed.decimal whose precision the cap, not the
	// physical size, rejects: a 418-byte fixed can hold 1006 digits, but
	// the cap stops at the same place it does for bytes.
	fixed := avro.MustParse(`{"type":"fixed","name":"F","size":418,
		"logicalType":"decimal","precision":1001,"scale":1001}`)
	assert.Nil(t, fixed.(*avro.FixedSchema).Logical())

	// A decimal at the cap is still a decimal.
	atCap := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":1000,"scale":1000}`)
	assert.Equal(t, avro.Decimal, atCap.(*avro.PrimitiveSchema).Logical().Type())
	var rat any
	require.NoError(t, avro.Unmarshal(atCap, []byte{0x00}, &rat))
	assert.Equal(t, big.NewRat(0, 1), rat)
}

// The decimal cap also holds where a decimal is used rather than parsed, so
// a schema built in Go cannot bypass it: decoding or encoding with a scale
// past the cap is an error, not unbounded work.
func TestFix_DecimalScaleCappedWhereUsed(t *testing.T) {
	bytesDec := avro.NewPrimitiveSchema(avro.Bytes, avro.NewDecimalLogicalSchema(200000, 200000))
	fixedDec, err := avro.NewFixedSchema("F", "", 4, avro.NewDecimalLogicalSchema(200000, 200000))
	require.NoError(t, err)

	var got any
	err = avro.Unmarshal(bytesDec, []byte{0x00}, &got)
	assert.Error(t, err, "decode bytes.decimal into any")
	assert.ErrorContains(t, err, "greater than the maximum")

	var rat big.Rat
	err = avro.Unmarshal(bytesDec, []byte{0x00}, &rat)
	assert.ErrorContains(t, err, "greater than the maximum", "decode bytes.decimal into big.Rat")

	err = avro.Unmarshal(fixedDec, []byte{0x80, 0x00, 0x00, 0x00}, &got)
	assert.ErrorContains(t, err, "greater than the maximum", "decode fixed.decimal")

	r := avro.NewReader(nil, 0).Reset([]byte{0x00})
	assert.Nil(t, r.ReadNext(bytesDec), "ReadNext")
	assert.Error(t, r.Error, "ReadNext")

	_, err = avro.Marshal(bytesDec, big.NewRat(1, 4))
	assert.Error(t, err, "encode bytes.decimal from *big.Rat")

	_, err = avro.Marshal(bytesDec, *big.NewRat(1, 4))
	assert.Error(t, err, "encode bytes.decimal from big.Rat")

	_, err = avro.Marshal(fixedDec, big.NewRat(1, 4))
	assert.Error(t, err, "encode fixed.decimal")
}

// FuzzSchemaReparse found a schema that parsed but whose marshalled form did
// not parse back: MarshalJSON wrote a fixed default, which parse stores as a
// [size]byte, as a JSON array, and a bytes default as a base64 string, but
// the specification defines both as JSON strings whose Unicode code points
// 0-255 map to byte values 0-255. A bytes default also re-parsed to different
// bytes, silently. The fuzzer's input is kept as a corpus seed at
// testdata/fuzz/FuzzSchemaReparse/cc94f53cf86f8ee4.
func TestFix_MarshalledDefaultsParseBack(t *testing.T) {
	s := avro.MustParse(`{
		"type": "record",
		"name": "R",
		"fields": [
			{"name": "zero", "type": {"type": "fixed", "name": "Zero", "size": 0}, "default": ""},
			{"name": "fix",  "type": {"type": "fixed", "name": "Fix",  "size": 3}, "default": "ab\u0000"},
			{"name": "by",   "type": "bytes", "default": "\u00ffx"},
			{"name": "arr",  "type": {"type": "array", "items": "bytes"}, "default": ["ab"]},
			{"name": "m",    "type": {"type": "map", "values": {"type": "fixed", "name": "MF", "size": 2}}, "default": {"k": "ab"}}
		]
	}`)

	full, err := json.Marshal(s)
	require.NoError(t, err)

	// Bytes and fixed defaults are strings, one code point per byte, not
	// arrays or base64, and bytes over 0x7f escape so they reparse as the
	// same byte.
	assert.Contains(t, string(full), `"default":""`)
	assert.Contains(t, string(full), `"default":"ab\u0000"`)
	assert.Contains(t, string(full), `"default":"\u00ffx"`)
	assert.Contains(t, string(full), `"default":["ab"]`)
	assert.Contains(t, string(full), `"default":{"k":"ab"}`)
	assert.NotContains(t, string(full), "YWI=")

	reparsed, err := avro.Parse(string(full))
	require.NoError(t, err)

	again, err := json.Marshal(reparsed)
	require.NoError(t, err)
	assert.JSONEq(t, string(full), string(again))

	want := s.(*avro.RecordSchema)
	got := reparsed.(*avro.RecordSchema)
	require.Len(t, got.Fields(), len(want.Fields()))
	for i, field := range want.Fields() {
		assert.Equal(t, field.Default(), got.Fields()[i].Default(), "field %s", field.Name())
	}
}

func TestFix_RecursiveRecordDefaultRejectedWithoutPanic(t *testing.T) {
	_, err := avro.Parse(`{"type":"record","name":"R","fields":[
		{"name":"next","type":"R","default":{}}]}`)
	require.Error(t, err)
}

func TestFix_RecordDefaultDoesNotInventMissingDefaults(t *testing.T) {
	_, err := avro.Parse(`{
		"type":"record","name":"Outer","fields":[{
			"name":"inner",
			"type":{"type":"record","name":"Inner","fields":[
				{"name":"required","type":"null"},
				{"name":"optional","type":["null","int"]}
			]},
			"default":{}
		}]
	}`)
	require.Error(t, err)
}

func TestFix_FixedDefaultMustHaveDeclaredSize(t *testing.T) {
	for _, def := range []string{`""`, `"a"`, `"abcd"`} {
		in := `{"type":"record","name":"R","fields":[{
			"name":"f","type":{"type":"fixed","name":"F","size":3},
			"default":` + def + `}]}`
		_, err := avro.Parse(in)
		require.Error(t, err, "default %s", def)
	}

	s, err := avro.Parse(`{"type":"record","name":"R","fields":[{
		"name":"f","type":{"type":"fixed","name":"F","size":3},"default":"abc"}]}`)
	require.NoError(t, err)
	assert.Equal(t, [3]byte{'a', 'b', 'c'}, s.(*avro.RecordSchema).Fields()[0].Default())
}

func TestFix_NumericDefaultsAreExactAndRangeChecked(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"9223372036854775807", math.MaxInt64},
		{"9007199254740993", 9007199254740993},
		{"1.5", 1},
		{"-2147483648", -2147483648},
	} {
		in := `{"type":"record","name":"R","fields":[{"name":"n","type":"long","default":` + tc.value + `}]}`
		s, err := avro.Parse(in)
		require.NoError(t, err, "long default %s", tc.value)
		assert.Equal(t, tc.want, s.(*avro.RecordSchema).Fields()[0].Default())
	}

	for _, tc := range []struct {
		value string
		want  int
	}{{"1.0", 1}, {"1e0", 1}, {"0e-100000", 0}} {
		in := `{"type":"record","name":"R","fields":[{"name":"n","type":"int","default":` + tc.value + `}]}`
		s, err := avro.Parse(in)
		require.NoError(t, err, "int default %s", tc.value)
		assert.Equal(t, tc.want, s.(*avro.RecordSchema).Fields()[0].Default(), "int default %s", tc.value)
	}

	for _, tc := range []struct{ typ, def string }{
		{"int", "1.5"},
		{"int", "1.0000000000000001"},
		{"int", "1e-100000"},
		{"int", "2147483648"},
		{"long", "1e100"},
		{"float", "3.4028236e38"},
	} {
		in := fmt.Sprintf(`{"type":"record","name":"R","fields":[
			{"name":"n","type":%q,"default":%s}]}`, tc.typ, tc.def)
		_, err := avro.Parse(in)
		require.Error(t, err, "%s default %s", tc.typ, tc.def)
	}
}

func TestFix_AliasCannotShadowDefinedName(t *testing.T) {
	for _, namedType := range []string{"record", "enum", "fixed"} {
		t.Run(namedType, func(t *testing.T) {
			var definition string
			switch namedType {
			case "record":
				definition = `{"type":"record","name":"S","aliases":["R"],"fields":[]}`
			case "enum":
				definition = `{"type":"enum","name":"S","aliases":["R"],"symbols":["A"]}`
			case "fixed":
				definition = `{"type":"fixed","name":"S","aliases":["R"],"size":1}`
			}
			_, err := avro.Parse(`{"type":"record","name":"Container","fields":[
				{"name":"first","type":{"type":"record","name":"R","fields":[]}},
				{"name":"second","type":` + definition + `},
				{"name":"ref","type":"R"}
			]}`)
			require.Error(t, err)
		})
	}
}

func TestFix_AmbiguousReservedKeyCaseIsRejected(t *testing.T) {
	_, err := avro.ParseWithCache(
		`{"type":"record","Name":"R","NAME":"S","fields":[]}`,
		"", &avro.SchemaCache{},
	)
	require.Error(t, err, "reserved keys must be matched case-sensitively")
}

func TestFix_EnumStringAllocationsAreBounded(t *testing.T) {
	symbols := make([]string, 2000)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("A%06d", i)
	}
	s, err := avro.NewEnumSchema("E", "", symbols)
	require.NoError(t, err)

	allocs := testing.AllocsPerRun(2, func() {
		_ = s.String()
	})
	require.Less(t, allocs, float64(100), "canonicalization must not allocate once per symbol")
}

func TestFix_TruncatedFixedRecordDoesNotAmplifyAllocations(t *testing.T) {
	var declaration bytes.Buffer
	declaration.WriteString(`{"type":"record","name":"R","fields":[`)
	for i := range 8 {
		if i > 0 {
			declaration.WriteByte(',')
		}
		fmt.Fprintf(&declaration, `{"name":"f%d","type":{"type":"fixed","name":"F%d","size":1048576}}`, i, i)
	}
	declaration.WriteString(`]}`)
	schema := avro.MustParse(declaration.String())
	cfg := avro.Config{DisableCaching: true}.Freeze()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var got any
	err := cfg.Unmarshal(schema, nil, &got)
	runtime.ReadMemStats(&after)

	require.Error(t, err)
	allocated := after.TotalAlloc - before.TotalAlloc
	assert.Less(t, allocated, uint64(4<<20), "allocated %d bytes for empty input", allocated)
}

func TestFix_ResetClearsReaderAndWriterErrors(t *testing.T) {
	r := avro.NewReader(nil, 0).Reset([]byte{0x80})
	_ = r.ReadInt()
	require.Error(t, r.Error)

	r.Reset([]byte{0x02})
	assert.Equal(t, int32(1), r.ReadInt())
	require.NoError(t, r.Error)

	w := avro.NewWriter(nil, 0)
	w.Error = io.ErrUnexpectedEOF
	w.Reset(nil)
	require.NoError(t, w.Error)
	w.WriteInt(1)
	require.NoError(t, w.Error)
}

// Refusing an alias that names a schema already in the cache broke the two
// commonest uses of a shared cache: parsing one schema with an alias twice
// (avro.Parse uses DefaultSchemaCache), and parsing a writer schema and then
// a reader that renames the writer's record and keeps its old name as an
// alias. An alias may still not repeat a name in its own schema, but one that
// names a type an earlier parse defined leaves that type where it is.
func TestFix_AliasesSurviveReparseAndRename(t *testing.T) {
	for _, s := range []string{
		`{"type":"record","name":"a.New","aliases":["a.Old"],"fields":[{"name":"x","type":"int"}]}`,
		`{"type":"enum","name":"a.E","aliases":["a.OldE"],"symbols":["A"]}`,
		`{"type":"fixed","name":"a.F","aliases":["a.OldF"],"size":2}`,
		`{"type":"record","name":"a.Twice","aliases":["a.Same","a.Same"],"fields":[]}`,
	} {
		cache := &avro.SchemaCache{}
		_, err := avro.ParseWithCache(s, "", cache)
		require.NoError(t, err, "first parse of %s", s)
		_, err = avro.ParseWithCache(s, "", cache)
		require.NoError(t, err, "second parse of %s", s)
	}

	cache := &avro.SchemaCache{}
	writer, err := avro.ParseWithCache(
		`{"type":"record","name":"b.Old","fields":[{"name":"x","type":"int"}]}`, "", cache,
	)
	require.NoError(t, err)
	reader, err := avro.ParseWithCache(
		`{"type":"record","name":"b.New","aliases":["b.Old"],"fields":[{"name":"x","type":"long"}]}`, "", cache,
	)
	require.NoError(t, err, "a reader whose alias is the writer's name")

	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	data, err := avro.Marshal(writer, map[string]any{"x": int32(7)})
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, avro.Unmarshal(resolved, data, &got))
	assert.Equal(t, map[string]any{"x": int64(7)}, got)

	// The name still refers to the type that has it.
	assert.Equal(t, writer.Fingerprint(), cache.Get("b.Old").Fingerprint())
	user, err := avro.ParseWithCache(
		`{"type":"record","name":"b.User","fields":[{"name":"o","type":"b.Old"}]}`, "", cache,
	)
	require.NoError(t, err)
	assert.Equal(t, writer.Fingerprint(), user.(*avro.RecordSchema).Fields()[0].Type().Fingerprint())

	// Listed twice, an alias that names the writer's record is still left out.
	_, err = avro.ParseWithCache(
		`{"type":"record","name":"b.Newer","aliases":["b.Old","b.Old"],"fields":[{"name":"x","type":"long"}]}`, "", cache,
	)
	require.NoError(t, err)
	assert.Equal(t, writer.Fingerprint(), cache.Get("b.Old").Fingerprint())
}

// A bytes decimal's precision comes from the schema alone, and every value
// decoded holds 10^scale as its denominator. With precision capped at
// 100000, a schema from an untrusted OCF header or registry made each
// two-byte value cost about 80 KB of heap and a millisecond to decode: a
// 1 MiB body asked for tens of gigabytes.
func TestFix_BytesDecimalScaleCannotAmplifyMemory(t *testing.T) {
	const n = 200
	schema := avro.MustParse(`{"type":"array","items":
		{"type":"bytes","logicalType":"decimal","precision":100000,"scale":100000}}`)
	body := binary.AppendVarint(nil, n)
	for range n {
		body = append(body, 0x02, 0x01) // one byte, the unscaled value 1
	}
	body = append(body, 0x00)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var got []any
	err := avro.Unmarshal(schema, body, &got)
	runtime.ReadMemStats(&after)

	require.NoError(t, err)
	require.Len(t, got, n)
	perValue := (after.TotalAlloc - before.TotalAlloc) / n
	assert.Less(t, perValue, uint64(4096), "allocated %d bytes per two-byte value", perValue)
}

// After a read error ReadInt returns 0, and union decoders took branch 0. When
// that branch is the record being decoded, an empty body walked the schema to
// MaxDepth and wrapped the error once per level: a two-way recursive record
// took more than a second and 2 GB of allocation to report that the body was
// empty, and a struct target 400 ms.
func TestFix_UnionAfterReadErrorDecodesNoBranch(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"Tree","fields":[
		{"name":"l","type":["Tree","null"]},{"name":"r","type":["Tree","null"]}]}`)
	type tree struct {
		L *tree `avro:"l"`
		R *tree `avro:"r"`
	}

	for name, target := range map[string]any{
		"map":    &map[string]any{},
		"any":    new(any),
		"struct": &tree{},
	} {
		err := avro.Unmarshal(schema, nil, target)
		require.Error(t, err, name)
		assert.Less(t, len(err.Error()), 1024, "%s: a %d-byte error for an empty body", name, len(err.Error()))
	}
}

// A float default of math.MaxFloat32 written the way Java's Float.toString
// and Go's strconv write it, 3.4028235e38, is a little above
// math.MaxFloat32 as a float64, and was refused once defaults were range
// checked. A float rounds it to math.MaxFloat32, as it does for anything
// within half a unit of it.
func TestFix_FloatDefaultAtFloat32Max(t *testing.T) {
	for def, want := range map[string]float32{
		"3.4028235e38":   math.MaxFloat32,
		"-3.4028235E+38": -math.MaxFloat32,
		"1e-50":          0,
	} {
		s, err := avro.ParseWithCache(`{"type":"record","name":"R","fields":[
			{"name":"f","type":"float","default":`+def+`}]}`, "", &avro.SchemaCache{})
		require.NoError(t, err, "float default %s", def)
		assert.Equal(t, want, s.(*avro.RecordSchema).Fields()[0].Default(), "float default %s", def)
	}

	_, err := avro.ParseWithCache(`{"type":"record","name":"R","fields":[
		{"name":"f","type":"float","default":3.4028236e38}]}`, "", &avro.SchemaCache{})
	require.Error(t, err, "a float default that rounds to infinity")

	field, err := avro.NewField("f", avro.NewPrimitiveSchema(avro.Float, nil), avro.WithDefault(3.4028235e38))
	require.NoError(t, err, "a float64 default within half a unit of math.MaxFloat32")
	assert.Equal(t, float32(math.MaxFloat32), field.Default())
	_, err = avro.NewField("f", avro.NewPrimitiveSchema(avro.Float, nil), avro.WithDefault(3.5e38))
	require.Error(t, err)

	// A schema built in Go with that default marshals to JSON that parses back.
	rec, err := avro.NewRecordSchema("R", "", []*avro.Field{field})
	require.NoError(t, err)
	full, err := json.Marshal(rec)
	require.NoError(t, err)
	_, err = avro.ParseWithCache(string(full), "", &avro.SchemaCache{})
	require.NoError(t, err, "%s", full)
}

// ParseProtocol decoded the protocol's JSON with every number a float64, so a
// long default above 2^53 in a protocol's types or messages still lost its
// low digits, and Long.MAX_VALUE, which rounds to 2^63, was refused.
func TestFix_ProtocolLongDefaultsAreExact(t *testing.T) {
	p, err := avro.ParseProtocol(`{"protocol":"P","namespace":"p","types":[
		{"type":"record","name":"R","fields":[
			{"name":"a","type":"long","default":9007199254740993},
			{"name":"b","type":"long","default":9223372036854775807}]}],
		"messages":{"m":{"request":[{"name":"c","type":"long","default":9007199254740995}],"response":"null"}},
		"x":1}`)
	require.NoError(t, err)

	rec := p.Types()[0].(*avro.RecordSchema)
	assert.Equal(t, int64(9007199254740993), rec.Fields()[0].Default())
	assert.Equal(t, int64(math.MaxInt64), rec.Fields()[1].Default())
	assert.Equal(t, int64(9007199254740995), p.Message("m").Request().Fields()[0].Default())
	assert.Equal(t, float64(1), p.Prop("x"), "custom properties keep float64 numbers")

	_, err = avro.ParseProtocol(`{"protocol":"P","messages":{}} {}`)
	require.Error(t, err, "trailing content after the protocol")
}

type typedNilUnionConverter struct{}

func (*typedNilUnionConverter) FromAny(any) error { return nil }

func (*typedNilUnionConverter) ToAny() (any, error) { return (*int64)(nil), nil }

// A UnionConverter whose ToAny returned a nil pointer of a concrete type, not
// a nil interface, made Marshal dereference it and panic.
func TestFix_UnionConverterToAnyTypedNil(t *testing.T) {
	var got []byte
	var err error
	require.NotPanics(t, func() {
		got, err = avro.Marshal(avro.MustParse(`["long","null"]`), &typedNilUnionConverter{})
	})
	require.NoError(t, err)
	assert.Equal(t, []byte{0x02}, got)

	require.NotPanics(t, func() {
		_, err = avro.Marshal(avro.MustParse(`["long","string"]`), &typedNilUnionConverter{})
	})
	require.Error(t, err)
}

// Parsing a schema into a cache that held types an earlier parse defined
// (avro.Parse shares DefaultSchemaCache, and ocf.NewDecoder and the registry
// client parse into it) rewrote the earlier parse's schemas. A type the new
// schema named first became a reference inside the earlier schema, whose
// String then named a type it no longer defined: it no longer parsed on its
// own, and an OCF file written with it could not be read. A type taken alone
// out of an earlier schema had a definition it shared with its parent copied
// into it, so the parent defined that type twice. Schemas added to a cache by
// hand were rewritten the same way.
func TestFix_ParseLeavesEarlierSchemasAlone(t *testing.T) {
	cache := &avro.SchemaCache{}
	x, err := avro.ParseWithCache(`{"type":"record","name":"X","namespace":"fixes.deref","fields":[
		{"name":"a","type":{"type":"record","name":"A","fields":[{"name":"n","type":"int"}]}},
		{"name":"y","type":{"type":"record","name":"Y","fields":[{"name":"a","type":"A"}]}}]}`, "", cache)
	require.NoError(t, err)
	before := x.String()

	value := map[string]any{"a": map[string]any{"n": 1}, "y": map[string]any{"a": map[string]any{"n": 2}}}
	for _, tc := range []struct {
		schema string
		value  any
	}{
		{
			schema: `{"type":"record","name":"fixes.deref.Z","fields":[
				{"name":"y","type":"fixes.deref.Y"},{"name":"x","type":"fixes.deref.X"}]}`,
			value: map[string]any{"y": map[string]any{"a": map[string]any{"n": 3}}, "x": value},
		},
		{
			schema: `{"type":"record","name":"fixes.deref.W","fields":[{"name":"y","type":"fixes.deref.Y"}]}`,
			value:  map[string]any{"y": map[string]any{"a": map[string]any{"n": 4}}},
		},
		{schema: `"fixes.deref.Y"`, value: map[string]any{"a": map[string]any{"n": 5}}},
		{
			// An alias that names an earlier type leaves the name to it.
			schema: `{"type":"record","name":"fixes.deref.V","aliases":["fixes.deref.X"],"fields":[
				{"name":"y","type":"fixes.deref.Y"},{"name":"x","type":"fixes.deref.X"}]}`,
			value: map[string]any{"y": map[string]any{"a": map[string]any{"n": 6}}, "x": value},
		},
	} {
		got, err := avro.ParseWithCache(tc.schema, "", cache)
		require.NoError(t, err)
		assert.Equal(t, before, x.String(), "X after parsing %s", tc.schema)

		alone, err := avro.ParseWithCache(got.String(), "", &avro.SchemaCache{})
		if assert.NoError(t, err, "what parsing %s returned, on its own", tc.schema) {
			data, err := avro.Marshal(got, tc.value)
			require.NoError(t, err)
			var back any
			require.NoError(t, avro.Unmarshal(alone, data, &back))
			assert.Equal(t, tc.value, back)
		}
	}
	_, err = avro.ParseWithCache(x.String(), "", &avro.SchemaCache{})
	assert.NoError(t, err, "X on its own")

	byHand := &avro.SchemaCache{}
	xs := avro.NewArraySchema(x)
	byHand.Add("fixes.deref.Xs", xs)
	byHand.Add("fixes.deref.A", x.(*avro.RecordSchema).Fields()[0].Type())
	xsBefore := xs.String()
	got, err := avro.ParseWithCache(`{"type":"record","name":"fixes.deref.U","fields":[
		{"name":"a","type":"fixes.deref.A"},{"name":"xs","type":"fixes.deref.Xs"}]}`, "", byHand)
	require.NoError(t, err)
	assert.Equal(t, before, x.String(), "X after parsing a schema that names it in a cache filled by hand")
	assert.Equal(t, xsBefore, xs.String(), "a schema added to a cache by hand")
	_, err = avro.ParseWithCache(got.String(), "", &avro.SchemaCache{})
	assert.NoError(t, err, "the schema parsed from a cache filled by hand, on its own")
}

// The same rewrite wrote into the earlier parse's schemas, even where it
// changed nothing, racing with every goroutine that used them (go test -race
// reports it).
func TestFix_ParseDoesNotWriteEarlierSchemas(t *testing.T) {
	cache := &avro.SchemaCache{}
	x, err := avro.ParseWithCache(`{"type":"record","name":"fixes.race.X","fields":[
		{"name":"y","type":{"type":"record","name":"Y","fields":[{"name":"a","type":"int"}]}}]}`, "", cache)
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			_ = x.String()
		}
	})
	for range 50 {
		for _, s := range []string{
			`{"type":"record","name":"fixes.race.Z","fields":[{"name":"x","type":"fixes.race.X"}]}`,
			`{"type":"record","name":"fixes.race.W","fields":[{"name":"y","type":"fixes.race.Y"},{"name":"x","type":"fixes.race.X"}]}`,
		} {
			_, err := avro.ParseWithCache(s, "", cache)
			assert.NoError(t, err)
		}
	}
	wg.Wait()
}

// An int or long default was checked exactly through big.Rat, whose parse is
// quadratic in the digits: a schema from an OCF header or a registry with a
// default of a million digits took more than a second to parse, against
// milliseconds for the same schema with a string default.
func TestFix_LongNumericDefaultsParseInLinearTime(t *testing.T) {
	const n = 1_000_000
	threes, zeros := strings.Repeat("3", n), strings.Repeat("0", n)
	parse := func(typ, def string) (any, time.Duration, error) {
		start := time.Now()
		s, err := avro.ParseWithCache(`{"type":"record","name":"R","fields":[
			{"name":"n","type":"`+typ+`","default":`+def+`}]}`, "", &avro.SchemaCache{})
		took := time.Since(start)
		if err != nil {
			return nil, took, err
		}
		return s.(*avro.RecordSchema).Fields()[0].Default(), took, nil
	}

	_, baseline, err := parse("string", `"`+threes+`"`)
	require.NoError(t, err)
	limit := 10*baseline + 50*time.Millisecond
	for _, tc := range []struct {
		typ, def string
		want     any
	}{
		{"long", "1." + threes, int64(1)},
		{"long", "-7." + threes, int64(-7)},
		{"long", "-9223372036854775808." + threes, int64(math.MinInt64)},
		{"long", "123" + zeros[:5000] + "e-5001", int64(12)},
		{"long", "1" + zeros[:17] + "." + threes, int64(1e17)},
		{"int", "1." + zeros, 1},
		{"int", "-12" + zeros[:5000] + "e-5000", -12},
	} {
		got, took, err := parse(tc.typ, tc.def)
		require.NoError(t, err, "%s default %.30s...", tc.typ, tc.def)
		assert.Equal(t, tc.want, got, "%s default %.30s...", tc.typ, tc.def)
		assert.Less(t, took, limit, "%s default %.30s... (a string default of the same size took %v)", tc.typ, tc.def, baseline)
	}

	for _, tc := range []struct{ typ, def string }{
		{"int", "1." + zeros + "1"},
		{"long", "9223372036854775808." + threes},
		{"long", "-9223372036854775809." + threes},
	} {
		_, took, err := parse(tc.typ, tc.def)
		assert.Error(t, err, "%s default %.30s...", tc.typ, tc.def)
		assert.Less(t, took, limit, "%s default %.30s... (a string default of the same size took %v)", tc.typ, tc.def, baseline)
	}
}

// An int or long default was checked against strconv.ParseFloat's reading
// before the exact one, and ParseFloat stops reading digits a long way before
// the end of a long mantissa: "0." followed by a million zeros and "1e1000001"
// is exactly 1, and ParseFloat reads it as 0, so the int default was refused
// and the long default became 0. Go 1.26's ParseFloat reads "-12", 5000 zeros
// and "e-5000" as -0 as well.
func TestFix_LongNumericDefaultsAreReadExactly(t *testing.T) {
	zeros := strings.Repeat("0", 1_000_000)
	tiny := "0." + zeros
	parse := func(typ, def string) (any, error) {
		s, err := avro.ParseWithCache(`{"type":"record","name":"R","fields":[
			{"name":"n","type":"`+typ+`","default":`+def+`}]}`, "", &avro.SchemaCache{})
		if err != nil {
			return nil, err
		}
		return s.(*avro.RecordSchema).Fields()[0].Default(), nil
	}

	for _, tc := range []struct {
		typ, def string
		want     any
	}{
		{"int", tiny + "1e1000001", 1},
		{"long", tiny + "1e1000001", int64(1)},
		{"long", tiny + "15e1000001", int64(1)},
		{"long", "-" + tiny + "7e1000002", int64(-70)},
		{"int", "-12" + zeros[:5000] + "e-5000", -12},
		{"long", "-12" + zeros[:5000] + "e-5000", int64(-12)},
	} {
		got, err := parse(tc.typ, tc.def)
		require.NoError(t, err, "%s default %.30s...%s", tc.typ, tc.def, tc.def[len(tc.def)-10:])
		assert.Equal(t, tc.want, got, "%s default %.30s...%s", tc.typ, tc.def, tc.def[len(tc.def)-10:])
	}

	for _, tc := range []struct{ typ, def string }{
		{"int", tiny + "1e1000011"},
		{"int", tiny + "15e1000001"},
		{"long", tiny + "1e1000020"},
	} {
		_, err := parse(tc.typ, tc.def)
		assert.Error(t, err, "%s default %.30s...%s", tc.typ, tc.def, tc.def[len(tc.def)-10:])
	}
}

// dataThenError returns all its data together with err from one Read, as
// io.Reader allows, and io.EOF from then on, as net/http's response body does
// after a Content-Length body ends early.
type dataThenError struct {
	data []byte
	err  error
	done bool
}

func (r *dataThenError) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, r.data), r.err
}

// The Reader dropped an error a Read returned with data and called Read
// again, so when that Read returned io.EOF a stream cut by a failure read as
// complete, and a value cut by one read as truncated input.
func TestFix_ReaderKeepsAnErrorReturnedWithData(t *testing.T) {
	boom := errors.New("connection reset")
	schema := avro.MustParse(`"long"`)

	dec := avro.NewDecoderForSchema(schema, &dataThenError{data: longs(1, 2), err: boom})
	var got []int64
	var err error
	for {
		var v int64
		if err = dec.Decode(&v); err != nil {
			break
		}
		got = append(got, v)
	}
	assert.Equal(t, []int64{1, 2}, got)
	assert.ErrorIs(t, err, boom, "between values")

	var v int64
	dec = avro.NewDecoderForSchema(schema, &dataThenError{data: []byte{0x80}, err: boom})
	assert.ErrorIs(t, dec.Decode(&v), boom, "inside a value")

	// io.EOF with the last bytes is still the clean end of the stream.
	dec = avro.NewDecoderForSchema(schema, &dataThenError{data: longs(3), err: io.EOF})
	require.NoError(t, dec.Decode(&v))
	assert.Equal(t, int64(3), v)
	assert.Equal(t, io.EOF, dec.Decode(&v))
}

// The decimal cap held for parsed schemas, and where a decimal is used for
// the scale of one built in Go, but not for its precision: a Go-built decimal
// of precision 5000 encoded and decoded values of thousands of digits. A
// negative scale read as scale 0, and a scale past the precision was taken
// as it was. A decimal the parser would refuse is now an error where it is
// used.
func TestFix_DecimalPrecisionCappedWhereUsed(t *testing.T) {
	for _, tc := range []struct{ prec, scale int }{{5000, 2}, {1001, 0}, {10, -5}, {10, 20}, {0, 0}} {
		name := fmt.Sprintf("precision %d, scale %d", tc.prec, tc.scale)
		bytesDec := avro.NewPrimitiveSchema(avro.Bytes, avro.NewDecimalLogicalSchema(tc.prec, tc.scale))
		fixedDec, err := avro.NewFixedSchema("F", "", 8, avro.NewDecimalLogicalSchema(tc.prec, tc.scale))
		require.NoError(t, err)

		_, err = avro.Marshal(bytesDec, big.NewRat(1, 1))
		assert.Error(t, err, "encode bytes.decimal from *big.Rat, %s", name)
		_, err = avro.Marshal(bytesDec, *big.NewRat(1, 1))
		assert.Error(t, err, "encode bytes.decimal from big.Rat, %s", name)
		_, err = avro.Marshal(fixedDec, big.NewRat(1, 1))
		assert.Error(t, err, "encode fixed.decimal, %s", name)

		var rat big.Rat
		assert.Error(t, avro.Unmarshal(bytesDec, []byte{0x02, 0x01}, &rat), "decode bytes.decimal into big.Rat, %s", name)
		var ptr *big.Rat
		assert.Error(t, avro.Unmarshal(bytesDec, []byte{0x02, 0x01}, &ptr), "decode bytes.decimal into *big.Rat, %s", name)
		var got any
		assert.Error(t, avro.Unmarshal(bytesDec, []byte{0x02, 0x01}, &got), "decode bytes.decimal into any, %s", name)
		assert.Error(t, avro.Unmarshal(fixedDec, make([]byte, 8), &got), "decode fixed.decimal, %s", name)
		r := avro.NewReader(nil, 0).Reset([]byte{0x02, 0x01})
		r.ReadNext(bytesDec)
		assert.Error(t, r.Error, "ReadNext, %s", name)
	}

	// At the cap a decimal still works.
	atCap := avro.NewPrimitiveSchema(avro.Bytes, avro.NewDecimalLogicalSchema(1000, 2))
	data, err := avro.Marshal(atCap, big.NewRat(1, 4))
	require.NoError(t, err)
	var rat big.Rat
	require.NoError(t, avro.Unmarshal(atCap, data, &rat))
	assert.Equal(t, big.NewRat(1, 4), &rat)
}

// A Go any that held its own address led the decoder round the loop with no
// record in between, so Config.MaxDepth never counted a level: the same fatal
// stack overflow as a cyclic struct. The depth error must not say only
// records, arrays and maps nest too deep, as none is in the loop.
func TestFix_DecodeIntoAnyHoldingItself(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		schema := avro.MustParse(`{"type":"record","name":"fixes.SelfAny","fields":[{"name":"a","type":"long"}]}`)
		var v any
		v = &v
		if err := avro.Unmarshal(schema, []byte{0x02}, &v); !isAnyDepthError(err) {
			childFail(fmt.Sprintf("decoding into an any that holds itself returned %v", err))
		}
	})
}

// The encoder looped the same way over a Go any that held its own address.
func TestFix_EncodeAnyHoldingItself(t *testing.T) {
	inChild(t, func() {
		debug.SetMaxStack(64 << 20)
		schema := avro.MustParse(`{"type":"record","name":"fixes.SelfAny","fields":[{"name":"a","type":"long"}]}`)
		var v any
		v = &v
		if _, err := avro.Marshal(schema, &v); !isAnyDepthError(err) {
			childFail(fmt.Sprintf("encoding an any that holds itself returned %v", err))
		}
	})
}

// isAnyDepthError reports whether err is the depth error, worded so that it
// fits a loop through a Go any.
func isAnyDepthError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Config.MaxDepth") &&
		!strings.Contains(err.Error(), "records, arrays and maps")
}

// One value that failed to encode broke an Encoder for good: every later
// Encode returned the first error until Reset, so a producer that logged and
// skipped a bad value stopped producing. A failed value now fails only
// itself, and none of its bytes reach the stream.
func TestFix_EncoderCarriesOnAfterAFailedValue(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"fixes.Pair","fields":[
		{"name":"a","type":"long"},{"name":"b","type":{"type":"enum","name":"fixes.Sym","symbols":["X","Y"]}}]}`)
	type pair struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	var buf bytes.Buffer
	enc := avro.NewEncoderForSchema(schema, &buf)
	require.NoError(t, enc.Encode(pair{A: 1, B: "X"}))
	require.Error(t, enc.Encode(pair{A: 3, B: "Z"}), "b is not a symbol")
	require.NoError(t, enc.Encode(pair{A: 4, B: "Y"}), "the value after the failed one")

	dec := avro.NewDecoderForSchema(schema, &buf)
	var got []pair
	for {
		var p pair
		if err := dec.Decode(&p); err != nil {
			require.Equal(t, io.EOF, err)
			break
		}
		got = append(got, p)
	}
	assert.Equal(t, []pair{{A: 1, B: "X"}, {A: 4, B: "Y"}}, got)
}

// A Go int under a union with both "int" and "long" took the int branch,
// chosen by type alone. Since the fork refuses an int that does not fit an
// Avro int, a value past 32 bits could not be encoded at all, though the long
// branch holds it. It now takes the long branch; a value that fits still
// takes the int branch.
func TestFix_GoIntPastInt32TakesTheLongBranch(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("a Go int always fits an Avro int here")
	}
	wide := int64(5_000_000_000)
	for _, s := range []string{`["null","int","long"]`, `["long","int"]`} {
		union := avro.MustParse(s).(*avro.UnionSchema)
		_, intPos := union.Types().Get("int")
		_, longPos := union.Types().Get("long")

		data, err := avro.Marshal(union, int(wide))
		require.NoError(t, err, s)
		assert.Equal(t, longs(int64(longPos), wide), data, s)
		var got any
		require.NoError(t, avro.Unmarshal(union, data, &got), s)
		assert.Equal(t, wide, got, s)

		data, err = avro.Marshal(union, 7)
		require.NoError(t, err, s)
		assert.Equal(t, longs(int64(intPos), 7), data, s)
	}

	_, err := avro.Marshal(avro.MustParse(`["null","int"]`), int(wide))
	assert.Error(t, err, "a union without long")
}

// A schema that named a type from the cache and also defined a type of a name
// used inside it parsed, though the two definitions differed: its String kept
// the first, its tree used the other and the cache took the parse's own, so
// data written with the schema did not read back with its String. Two earlier
// parses' definitions of one name, met in one schema, did the same. Such a
// schema is now refused, as Java refuses it; one whose definitions agree, as
// after parsing the same schema again, still parses.
func TestFix_ParseRefusesTwoDefinitionsOfOneName(t *testing.T) {
	enum := func(symbols string) string {
		return `{"type":"enum","name":"fixes.redef.E","symbols":[` + symbols + `]}`
	}
	x := func(symbols string) string {
		return `{"type":"record","name":"fixes.redef.X","fields":[{"name":"e","type":` + enum(symbols) + `}]}`
	}
	cache := &avro.SchemaCache{}
	_, err := avro.ParseWithCache(x(`"A","B"`), "", cache)
	require.NoError(t, err)

	for _, s := range []string{
		`{"type":"record","name":"fixes.redef.Z1","fields":[
			{"name":"x","type":"fixes.redef.X"},{"name":"e2","type":` + enum(`"P","Q","R"`) + `}]}`,
		`{"type":"record","name":"fixes.redef.Z2","fields":[
			{"name":"e2","type":` + enum(`"P","Q","R"`) + `},{"name":"x","type":"fixes.redef.X"}]}`,
	} {
		_, err := avro.ParseWithCache(s, "", cache)
		assert.ErrorContains(t, err, `duplicate name "fixes.redef.E" with a different definition`, s)
	}
	cached := cache.Get("fixes.redef.E")
	require.NotNil(t, cached)
	assert.Equal(t, `{"name":"fixes.redef.E","type":"enum","symbols":["A","B"]}`, cached.(*avro.RefSchema).Schema().String(),
		"a refused parse leaves the cache alone")

	got, err := avro.ParseWithCache(`{"type":"record","name":"fixes.redef.Z3","fields":[
		{"name":"x","type":"fixes.redef.X"},{"name":"e2","type":`+enum(`"A","B"`)+`}]}`, "", cache)
	require.NoError(t, err, "a second definition that agrees")
	alone, err := avro.ParseWithCache(got.String(), "", &avro.SchemaCache{})
	require.NoError(t, err)
	value := map[string]any{"x": map[string]any{"e": "B"}, "e2": "A"}
	data, err := avro.Marshal(got, value)
	require.NoError(t, err)
	var back any
	require.NoError(t, avro.Unmarshal(alone, data, &back))
	assert.Equal(t, value, back)

	// W holds the E an earlier parse of X defined.
	cache = &avro.SchemaCache{}
	_, err = avro.ParseWithCache(x(`"A","B"`), "", cache)
	require.NoError(t, err)
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.W","fields":[{"name":"e","type":"fixes.redef.E"}]}`, "", cache)
	require.NoError(t, err)
	_, err = avro.ParseWithCache(x(`"A","B"`), "", cache)
	require.NoError(t, err, "the same schema again")
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.V1","fields":[
		{"name":"x","type":"fixes.redef.X"},{"name":"w","type":"fixes.redef.W"}]}`, "", cache)
	require.NoError(t, err, "two earlier definitions that agree")
	_, err = avro.ParseWithCache(x(`"C"`), "", cache)
	require.NoError(t, err, "a later parse may define a cached name again")
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.V2","fields":[
		{"name":"x","type":"fixes.redef.X"},{"name":"w","type":"fixes.redef.W"}]}`, "", cache)
	assert.ErrorContains(t, err, `duplicate name "fixes.redef.E" with a different definition`, "two earlier definitions that differ")

	// Records compare field by field, a recursive one included.
	cache = &avro.SchemaCache{}
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.R","fields":[
		{"name":"l","type":{"type":"record","name":"fixes.redef.L","fields":[
			{"name":"n","type":"int"},{"name":"next","type":["null","fixes.redef.L"]}]}}]}`, "", cache)
	require.NoError(t, err)
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.S1","fields":[
		{"name":"r","type":"fixes.redef.R"},
		{"name":"l2","type":{"type":"record","name":"fixes.redef.L","fields":[
			{"name":"n","type":"long"},{"name":"next","type":["null","fixes.redef.L"]}]}}]}`, "", cache)
	assert.ErrorContains(t, err, `duplicate name "fixes.redef.L" with a different definition`, "a record that differs")
	_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.S2","fields":[
		{"name":"r","type":"fixes.redef.R"},
		{"name":"l2","type":{"type":"record","name":"fixes.redef.L","fields":[
			{"name":"n","type":"int"},{"name":"next","type":["null","fixes.redef.L"]}]}}]}`, "", cache)
	assert.NoError(t, err, "a recursive record that agrees")

	// One refused case for each part of a definition, each differing from
	// the cached type in that part alone.
	for _, tc := range []struct{ what, cachedType, cached, ownType, own string }{
		{"a union branch", "record", `{"name":"u","type":["null","int"]}`, "record", `{"name":"u","type":["null","long"]}`},
		{"array items", "record", `{"name":"a","type":{"type":"array","items":"int"}}`, "record", `{"name":"a","type":{"type":"array","items":"long"}}`},
		{"map values", "record", `{"name":"m","type":{"type":"map","values":"int"}}`, "record", `{"name":"m","type":{"type":"map","values":"long"}}`},
		{"a field name", "record", `{"name":"x","type":"int"}`, "record", `{"name":"y","type":"int"}`},
		{"error against record", "error", `{"name":"x","type":"int"}`, "record", `{"name":"x","type":"int"}`},
	} {
		cache := &avro.SchemaCache{}
		_, err := avro.ParseWithCache(`{"type":"record","name":"fixes.redef.P","fields":[
			{"name":"q","type":{"type":"`+tc.cachedType+`","name":"fixes.redef.Q","fields":[`+tc.cached+`]}}]}`, "", cache)
		require.NoError(t, err, tc.what)
		_, err = avro.ParseWithCache(`{"type":"record","name":"fixes.redef.T","fields":[
			{"name":"p","type":"fixes.redef.P"},
			{"name":"q2","type":{"type":"`+tc.ownType+`","name":"fixes.redef.Q","fields":[`+tc.own+`]}}]}`, "", cache)
		assert.ErrorContains(t, err, `duplicate name "fixes.redef.Q" with a different definition`, tc.what)
	}
}

type (
	fixCount int
	fixWide  int64
	fixSmall uint16
)

// A pointer to an integer under a union of more than two branches, such as a
// *int under ["null","int","long"], went to the type resolver, which knows no
// pointer types: every value failed with "unable to resolve type *int". So
// did a named integer type, or a uint8, uint16 or uint32, held by value under
// any union. A nil pointer now
// takes the null branch, and the value it points to takes the branch its type
// takes held by value; a Go int that fits an Avro int takes "int", and one
// that does not takes "long".
func TestFix_PointerToIntegerUnderAUnion(t *testing.T) {
	union := avro.MustParse(`["null","int","long"]`)
	i, i8, i16, i32, i64 := 7, int8(-3), int16(300), int32(1<<30), int64(7)
	u8, u16, u32 := uint8(200), uint16(60000), uint32(4_000_000_000)
	count, wide, small := fixCount(7), fixWide(7), fixSmall(9)
	ip := &i
	for _, tc := range []struct {
		name string
		v    any
		want []byte
	}{
		{"nil *int", (*int)(nil), longs(0)},
		{"*int", &i, longs(1, 7)},
		{"*int8", &i8, longs(1, -3)},
		{"*int16", &i16, longs(1, 300)},
		{"*int32", &i32, longs(1, 1<<30)},
		{"*int64", &i64, longs(2, 7)},
		{"*uint8", &u8, longs(1, 200)},
		{"*uint16", &u16, longs(1, 60000)},
		{"*uint32", &u32, longs(2, 4_000_000_000)},
		{"uint16", u16, longs(1, 60000)},
		{"*named int", &count, longs(1, 7)},
		{"named int", count, longs(1, 7)},
		{"*named int64", &wide, longs(2, 7)},
		{"named uint16", small, longs(1, 9)},
		{"**int", &ip, longs(1, 7)},
		{"nil **int", (**int)(nil), longs(0)},
		{"**int to nil", new(*int), longs(0)},
	} {
		got, err := avro.Marshal(union, tc.v)
		if assert.NoError(t, err, tc.name) {
			assert.Equal(t, tc.want, got, tc.name)
		}
	}

	if strconv.IntSize == 64 {
		wide64 := int64(5_000_000_000)
		wideInt := int(wide64)
		wideCount := fixCount(wideInt)
		for name, v := range map[string]any{"*int": &wideInt, "*named int": &wideCount, "named int": wideCount} {
			got, err := avro.Marshal(union, v)
			if assert.NoError(t, err, "%s past 32 bits", name) {
				assert.Equal(t, longs(2, 5_000_000_000), got, "%s past 32 bits", name)
			}
		}
	}

	// In a record field, and held by an any.
	rec := avro.MustParse(`{"type":"record","name":"fixes.PtrUnion","fields":[{"name":"v","type":["null","int","long"]}]}`)
	type withPtr struct {
		V *int `avro:"v"`
	}
	got, err := avro.Marshal(rec, withPtr{V: &i})
	require.NoError(t, err)
	assert.Equal(t, longs(1, 7), got)
	got, err = avro.Marshal(rec, withPtr{})
	require.NoError(t, err)
	assert.Equal(t, longs(0), got)
	got, err = avro.Marshal(rec, map[string]any{"v": &i})
	require.NoError(t, err)
	assert.Equal(t, longs(1, 7), got)

	// Without a null branch a nil pointer has nowhere to go; Go's uint and
	// uint64 have no Avro integer, as outside a union.
	noNull := avro.MustParse(`["int","long"]`)
	got, err = avro.Marshal(noNull, &i)
	require.NoError(t, err)
	assert.Equal(t, longs(0, 7), got)
	_, err = avro.Marshal(noNull, (*int)(nil))
	assert.Error(t, err, "nil under a union without null")
	got, err = avro.Marshal(avro.MustParse(`["int","null","long"]`), (*int)(nil))
	require.NoError(t, err)
	assert.Equal(t, longs(1), got, "nil under a union whose null is second")
	u, u64 := uint(1), uint64(1)
	_, err = avro.Marshal(union, &u)
	assert.Error(t, err, "*uint")
	_, err = avro.Marshal(union, &u64)
	assert.Error(t, err, "*uint64")
}

// A plain time.Time or time.Duration under a union of several types for it
// went to the one that the resolver had registered first, whatever that lost:
// beside a date a time.Time lost its time of day, and beside a type in
// milliseconds both lost their microseconds, with no error. A value now goes to
// a timestamp before a date, and to a finer unit before a coarser one, but not
// to a type whose range it is outside while another can hold it. A pointer to a
// time.Time was refused under such a union.
func TestFix_TimeUnderAUnionOfSeveralTimeTypes(t *testing.T) {
	const (
		date        = `{"type":"int","logicalType":"date"}`
		millis      = `{"type":"long","logicalType":"timestamp-millis"}`
		micros      = `{"type":"long","logicalType":"timestamp-micros"}`
		nanos       = `{"type":"long","logicalType":"timestamp-nanos"}`
		localMillis = `{"type":"long","logicalType":"local-timestamp-millis"}`
		localMicros = `{"type":"long","logicalType":"local-timestamp-micros"}`
		localNanos  = `{"type":"long","logicalType":"local-timestamp-nanos"}`
		timeMillis  = `{"type":"int","logicalType":"time-millis"}`
		timeMicros  = `{"type":"long","logicalType":"time-micros"}`
	)
	now := time.Date(2026, 12, 25, 1, 2, 3, 456_789_012, time.UTC)
	// Outside the range of nanoseconds, of microseconds, and of a date.
	early := time.Date(1600, 2, 3, 4, 5, 6, 789_000_000, time.UTC)
	late := time.Date(300_000, 2, 3, 4, 5, 6, 789_000_000, time.UTC)
	latest := time.Date(200_000_000, 2, 3, 4, 5, 6, 0, time.UTC)
	days := func(t time.Time) int64 { return t.Truncate(24*time.Hour).Unix() / 86400 }
	// wall is what a local timestamp holds of t: the time its clock shows.
	wall := func(t time.Time) time.Time {
		t = t.Local()
		return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	}
	const (
		short = 90 * time.Microsecond
		long  = 600 * time.Hour // More milliseconds than an int holds.
	)

	for _, tc := range []struct {
		name  string
		union string
		value any
		want  []byte
	}{
		{"a timestamp before a date", `["null",` + micros + `,` + date + `]`, now, longs(1, now.UnixMicro())},
		{"wherever the union has it", `["null",` + date + `,` + micros + `]`, now, longs(2, now.UnixMicro())},
		{"a coarse timestamp too", `[` + date + `,` + millis + `]`, now, longs(1, now.UnixMilli())},
		{"a local timestamp too", `[` + date + `,` + localMillis + `]`, now, longs(1, wall(now).UnixMilli())},
		{"the finest timestamp", `[` + date + `,` + millis + `,` + micros + `,` + nanos + `]`, now, longs(3, now.UnixNano())},
		{"micros before millis", `[` + millis + `,` + micros + `]`, now, longs(1, now.UnixMicro())},
		{"the finest local timestamp", `[` + localMillis + `,` + localMicros + `,` + localNanos + `]`, now, longs(2, wall(now).UnixNano())},
		// A local timestamp does not hold which instant it is.
		{"an instant before a local time", `[` + localNanos + `,` + millis + `]`, now, longs(1, now.UnixMilli())},
		{"a time that micros holds", `[` + nanos + `,` + micros + `,` + millis + `]`, early, longs(1, early.UnixMicro())},
		{"a time that local nanos do not hold", `[` + localNanos + `,` + localMicros + `]`, early, longs(1, wall(early).UnixMicro())},
		{"a time that millis holds", `[` + nanos + `,` + micros + `,` + millis + `]`, late, longs(2, late.UnixMilli())},
		{"a time that only a date holds", `[` + nanos + `,` + date + `]`, early, longs(1, days(early))},
		{"the zero time", `["null",` + nanos + `,` + date + `]`, time.Time{}, longs(2, days(time.Time{}))},
		{"a time that a date does not hold", `[` + date + `,` + millis + `]`, latest, longs(1, latest.UnixMilli())},
		{"one type for a time", `["null",` + date + `,"string"]`, now, longs(1, days(now))},

		{"a duration", `["null",` + timeMillis + `,` + timeMicros + `]`, short, longs(2, short.Microseconds())},
		{"a duration that millis do not hold", `[` + timeMicros + `,` + timeMillis + `]`, long, longs(0, long.Microseconds())},
		{"one type for a duration", `["null",` + timeMillis + `,"string"]`, long / 10, longs(1, (long / 10).Milliseconds())},

		{"a pointer", `["null",` + date + `,` + micros + `]`, &now, longs(2, now.UnixMicro())},
		{"a pointer to a time that nanos do not hold", `["null",` + nanos + `,` + date + `]`, &early, longs(2, days(early))},
		{"a pointer to a pointer", `["null",` + date + `,` + micros + `]`, new(&now), longs(2, now.UnixMicro())},
		{"a nil pointer", `[` + date + `,"null",` + micros + `]`, (*time.Time)(nil), longs(1)},
		{"a pointer to a duration", `["null",` + timeMillis + `,` + timeMicros + `]`, new(short), longs(2, short.Microseconds())},
		{"a nil pointer to a duration", `["null",` + timeMillis + `,` + timeMicros + `]`, (*time.Duration)(nil), longs(0)},

		{"a date by name", `[` + date + `,` + micros + `]`, map[string]any{"int.date": now}, longs(0, days(now))},
		{"millis by name", `[` + millis + `,` + micros + `]`, map[string]any{"long.timestamp-millis": now}, longs(0, now.UnixMilli())},
		{"a duration by name", `[` + timeMillis + `,` + timeMicros + `]`, map[string]any{"int.time-millis": long / 10}, longs(0, (long / 10).Milliseconds())},
	} {
		got, err := avro.Marshal(avro.MustParse(tc.union), tc.value)
		if assert.NoError(t, err, tc.name) {
			assert.Equal(t, tc.want, got, tc.name)
		}
	}

	_, err := avro.Marshal(avro.MustParse(`[`+nanos+`,`+micros+`]`), late)
	assert.ErrorContains(t, err, "out of range", "a time that neither type holds")
	_, err = avro.Marshal(avro.MustParse(`[`+date+`,`+micros+`]`), (*time.Time)(nil))
	assert.ErrorContains(t, err, "without null", "a nil pointer under a union without null")

	// In a record's fields, held by an any, and in an array and a map.
	const union = `["null",` + date + `,` + micros + `]`
	rec := avro.MustParse(`{"type":"record","name":"fixes.TimeUnion","fields":[
		{"name":"value","type":` + union + `},{"name":"pointer","type":` + union + `},{"name":"held","type":` + union + `},
		{"name":"none","type":` + union + `},{"name":"list","type":{"type":"array","items":` + union + `}},
		{"name":"pairs","type":{"type":"map","values":` + union + `}},
		{"name":"took","type":["null",` + timeMillis + `,` + timeMicros + `]}]}`)
	type times struct {
		Value   time.Time            `avro:"value"`
		Pointer *time.Time           `avro:"pointer"`
		Held    any                  `avro:"held"`
		None    *time.Time           `avro:"none"`
		List    []time.Time          `avro:"list"`
		Pairs   map[string]time.Time `avro:"pairs"`
		Took    time.Duration        `avro:"took"`
	}
	at := now.Truncate(time.Microsecond)
	want := map[string]any{
		"value": at, "pointer": at, "held": at, "none": nil,
		"list": []any{at}, "pairs": map[string]any{"k": at}, "took": short,
	}
	for name, value := range map[string]any{
		"a struct": times{Value: now, Pointer: &now, Held: now, List: []time.Time{now}, Pairs: map[string]time.Time{"k": now}, Took: short},
		"a map": map[string]any{
			"value": now, "pointer": &now, "held": now, "none": (*time.Time)(nil),
			"list": []any{now}, "pairs": map[string]any{"k": &now}, "took": short,
		},
	} {
		data, err := avro.Marshal(rec, value)
		require.NoError(t, err, name)
		var got any
		require.NoError(t, avro.Unmarshal(rec, data, &got), name)
		assert.Equal(t, want, got, name)
	}

	// The range of a local timestamp is one of times that the clock shows.
	prev := time.Local
	time.Local = time.FixedZone("test", 5*60*60+30*60)
	defer func() { time.Local = prev }()
	edge := time.Unix(0, math.MaxInt64).Add(-time.Hour)
	got, err := avro.Marshal(avro.MustParse(`[`+localNanos+`,`+localMicros+`]`), edge)
	require.NoError(t, err)
	assert.Equal(t, longs(1, wall(edge).UnixMicro()), got)
}

// schemaPart parses typ as the type of a field that comes after def, a
// definition of fixes.part.T, and returns that field's type alone: a schema
// that names fixes.part.T and does not define it, as a part of a larger schema
// or a type from SchemaCache.Get can.
func schemaPart(t *testing.T, def, typ string) avro.Schema {
	t.Helper()
	whole, err := avro.ParseWithCache(`{"type":"record","name":"fixes.part.Whole","fields":[
		{"name":"def","type":`+def+`},{"name":"part","type":`+typ+`}]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	return whole.(*avro.RecordSchema).Fields()[1].Type()
}

// A Config keeps the codecs of a resolved schema, and found them again by the
// writer's canonical text. For a writer's schema that names a type and does not
// define it, that text is the same whatever the type holds. Data of a second
// version of the writer was then decoded as the first version's, with no
// error: a number read as 0, an enum's symbol as another one, and a field as
// its default.
func TestFix_ResolvedSchemasOfUnlikeWritersShareNoCodec(t *testing.T) {
	record := func(fields string) string {
		return `{"type":"record","name":"fixes.part.T","fields":[` + fields + `]}`
	}
	enum := func(symbols string) string {
		return `{"type":"enum","name":"fixes.part.T","symbols":[` + symbols + `]}`
	}
	type writer struct {
		def         string
		value, want any
	}
	for _, typ := range []struct {
		name, reader string
		writers      [2]writer
	}{
		{"number", record(`{"name":"n","type":"double"}`), [2]writer{
			{record(`{"name":"n","type":"long"}`), map[string]any{"n": int64(3)}, map[string]any{"n": 3.0}},
			{record(`{"name":"n","type":"float"}`), map[string]any{"n": float32(3)}, map[string]any{"n": 3.0}},
		}},
		{"symbol", enum(`"A","B","C"`), [2]writer{{enum(`"A","B"`), "B", "B"}, {enum(`"B","A"`), "B", "B"}}},
		{"field", record(`{"name":"n","type":"double"},{"name":"s","type":"string","default":"none"}`), [2]writer{
			{record(`{"name":"n","type":"long"}`), map[string]any{"n": int64(3)}, map[string]any{"n": 3.0, "s": "none"}},
			{
				record(`{"name":"n","type":"long"},{"name":"s","type":"string"}`),
				map[string]any{"n": int64(3), "s": "some"},
				map[string]any{"n": 3.0, "s": "some"},
			},
		}},
	} {
		for _, in := range []struct {
			name, reader, writer string
			hold                 func(any) any
		}{
			{"an array", `{"type":"array","items":"fixes.part.T"}`, `{"type":"array","items":"fixes.part.T"}`, func(v any) any { return []any{v} }},
			{"a map", `{"type":"map","values":"fixes.part.T"}`, `{"type":"map","values":"fixes.part.T"}`, func(v any) any { return map[string]any{"k": v} }},
			{"a union", `["null","fixes.part.T"]`, `["null","fixes.part.T"]`, func(v any) any { return map[string]any{"fixes.part.T": v} }},
			{"the writer's union", `"fixes.part.T"`, `["fixes.part.T"]`, func(v any) any { return map[string]any{"fixes.part.T": v} }},
			{
				"a record field", `{"type":"record","name":"fixes.part.R","fields":[{"name":"f","type":"fixes.part.T"}]}`,
				`{"type":"record","name":"fixes.part.R","fields":[{"name":"f","type":"fixes.part.T"}]}`, func(v any) any { return map[string]any{"f": v} },
			},
		} {
			for first := range typ.writers {
				t.Run(fmt.Sprintf("%s in %s, version %d first", typ.name, in.name, first+1), func(t *testing.T) {
					api := avro.Config{}.Freeze()
					reader := schemaPart(t, typ.reader, in.reader)
					for _, w := range []writer{typ.writers[first], typ.writers[1-first]} {
						schema := schemaPart(t, w.def, in.writer)
						data, err := api.Marshal(schema, in.hold(w.value))
						require.NoError(t, err)
						resolved, err := avro.NewSchemaCompatibility().Resolve(reader, schema)
						require.NoError(t, err)
						var got any
						require.NoError(t, api.Unmarshal(resolved, data, &got))
						assert.Equal(t, in.hold(w.want), got)
					}
				})
			}
		}
	}
}

type (
	fixAmount struct {
		N float64 `avro:"n"`
	}
	fixLine struct {
		Price fixAmount `avro:"price"`
	}
	fixPriced interface{ price() float64 }
)

func (l *fixLine) price() float64 { return l.Price.N }

// A record that a Go struct holds in a field of an interface type is decoded
// with its own part of the schema. The same fault reached whole schemas there:
// the price of a second version of the writer read as 0.
func TestFix_ResolvedRecordsInAnInterfaceShareNoCodec(t *testing.T) {
	order := func(typ string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.Held","fields":[
			{"name":"total","type":{"type":"record","name":"fixes.HeldAmount","fields":[{"name":"n","type":"`+typ+`"}]}},
			{"name":"line","type":{"type":"record","name":"fixes.HeldLine","fields":[{"name":"price","type":"fixes.HeldAmount"}]}}
		]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	type held struct {
		Total fixAmount `avro:"total"`
		Line  fixPriced `avro:"line"`
	}
	reader := order("double")
	api := avro.Config{}.Freeze()
	for _, w := range []struct {
		typ string
		n   any
	}{{"long", int64(3)}, {"float", float32(3)}} {
		writer := order(w.typ)
		amount := map[string]any{"n": w.n}
		data, err := api.Marshal(writer, map[string]any{"total": amount, "line": map[string]any{"price": amount}})
		require.NoError(t, err)
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
		require.NoError(t, err)
		got := held{Line: &fixLine{}}
		require.NoError(t, api.Unmarshal(resolved, data, &got), w.typ)
		assert.Equal(t, held{Total: fixAmount{3}, Line: &fixLine{fixAmount{3}}}, got, w.typ)
	}
}

// Nor did that cache tell which of the writer's fields a reader leaves out. Of
// two versions of a reader, the one with a field that the other lacks read it
// as its zero value, and the one without it was given it, with no error.
func TestFix_ResolvedSchemasOfUnlikeReadersShareNoCodec(t *testing.T) {
	record := func(fields string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"array","items":
			{"type":"record","name":"fixes.Reading","fields":[`+fields+`]}}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	type reading struct {
		ID   int    `avro:"id"`
		Note string `avro:"note"`
		N    any    `avro:"n"`
	}
	writer := record(`{"name":"id","type":"int"},{"name":"note","type":"string"},{"name":"n","type":"int"}`)
	data, err := avro.Marshal(writer, []any{map[string]any{"id": 1, "note": "late", "n": 2}})
	require.NoError(t, err)

	// The readers take the number as it was written, or as a long.
	for typ, two := range map[string]any{"int": 2, "long": int64(2)} {
		n := `{"name":"n","type":"` + typ + `"}`
		all := record(`{"name":"id","type":"int"},{"name":"note","type":"string"},` + n)
		noID := record(`{"name":"note","type":"string"},` + n)
		noNote := record(`{"name":"id","type":"int"},` + n)
		want := map[avro.Schema][]reading{all: {{1, "late", two}}, noID: {{0, "late", two}}, noNote: {{1, "", two}}}
		for _, order := range [][]avro.Schema{{noNote, all, noID}, {all, noID, noNote}, {noID, noNote, all}} {
			api := avro.Config{}.Freeze()
			for _, reader := range order {
				resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
				require.NoError(t, err)
				var got []reading
				require.NoError(t, api.Unmarshal(resolved, data, &got))
				assert.Equal(t, want[reader], got, "the reader %s", reader)
			}
		}
	}
}

// A record met again inside itself, before resolving had come to what differs
// in it, counted as the reader's own. A type in between, such as the array of a
// tree's branches, then shared its codec with the same part of a schema
// resolved against another writer.
func TestFix_PartsOfResolvedRecursiveSchemasShareNoCodec(t *testing.T) {
	tree := func(typ string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.Tree","fields":[
			{"name":"branches","type":{"type":"array","items":"fixes.Tree"}},{"name":"size","type":"`+typ+`"}]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	branches := func(schema avro.Schema) avro.Schema { return schema.(*avro.RecordSchema).Fields()[0].Type() }
	reader := tree("double")
	api := avro.Config{}.Freeze()
	for _, w := range []struct {
		typ  string
		size any
	}{{"long", int64(3)}, {"float", float32(3)}} {
		writer := tree(w.typ)
		data, err := api.Marshal(branches(writer), []any{map[string]any{"branches": []any{}, "size": w.size}})
		require.NoError(t, err)
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
		require.NoError(t, err)
		var got any
		require.NoError(t, api.Unmarshal(branches(resolved), data, &got), w.typ)
		assert.Equal(t, []any{map[string]any{"branches": []any{}, "size": 3.0}}, got, w.typ)
	}
}

// One schema can hold two versions of a type that differ in a default or an
// alias alone, such as a cached type's and its own. Compatible and Resolve
// gave the second version the answer they had for the first. A field that the
// writer lacks and that has no default was then read out of the data that
// follows it, and a union's first branch took a value of its second.
func TestFix_CompatibilityTellsVersionsOfATypeApart(t *testing.T) {
	parse := func(cache *avro.SchemaCache, schema string) avro.Schema {
		parsed, err := avro.ParseWithCache(schema, "", cache)
		require.NoError(t, err)
		return parsed
	}
	money := func(more, fields string) string {
		return `{"type":"record","name":"fixes.two.Money",` + more + `"fields":[{"name":"amount","type":"long"}` + fields + `]}`
	}
	const line = `{"type":"record","name":"fixes.two.Line","fields":[{"name":"price","type":"fixes.two.Money"}]}`

	for _, tc := range []struct{ name, first, second, writer string }{
		{"a default", money("", `,{"name":"scale","type":"int","default":2}`), money("", `,{"name":"scale","type":"int"}`), money("", "")},
		{
			"a field's alias", money("", `,{"name":"scale","type":"int","aliases":["digits"]}`),
			money("", `,{"name":"scale","type":"int"}`), money("", `,{"name":"digits","type":"int"}`),
		},
	} {
		order := func(price string) string {
			return `{"type":"record","name":"fixes.two.Order","fields":[{"name":"line","type":` + price + `},
				{"name":"total","type":"fixes.two.Money"},{"name":"note","type":"string"}]}`
		}
		cache := &avro.SchemaCache{}
		parse(cache, tc.first)
		parse(cache, line)
		parse(cache, tc.second)
		reader := parse(cache, order(`"fixes.two.Line"`))
		writer := parse(&avro.SchemaCache{}, order(strings.Replace(line, `"fixes.two.Money"`, tc.writer, 1)))

		const want = "reader field scale is missing in writer schema and has no default"
		assert.ErrorContains(t, avro.NewSchemaCompatibility().Compatible(reader, writer), want, tc.name)
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
		if !assert.ErrorContains(t, err, want, tc.name) {
			value := map[string]any{"amount": 250, "digits": 3}
			data, err := avro.Marshal(writer, map[string]any{
				"line": map[string]any{"price": value}, "total": value, "note": "021 555 0123, call before noon",
			})
			require.NoError(t, err)
			var got any
			err = avro.Unmarshal(resolved, data, &got)
			t.Errorf("%s: decoded %v, %v", tc.name, got, err)
		}
	}

	// The first version of Money may read the writer's Cash, by its alias. The
	// second may not, and stands before Cash in a union.
	const cash = `{"type":"record","name":"fixes.two.Cash","fields":[{"name":"amount","type":"long"},{"name":"tax","type":"int"}]}`
	paid := func(line, paid string) string {
		return `{"type":"record","name":"fixes.two.Paid","fields":[{"name":"line","type":` + line + `},{"name":"paid","type":` + paid + `}]}`
	}
	cache := &avro.SchemaCache{}
	parse(cache, money(`"aliases":["fixes.two.Cash"],`, ""))
	parse(cache, line)
	reader := parse(cache, paid(`"fixes.two.Line"`, `[`+money("", "")+`,`+cash+`]`))
	writer := parse(&avro.SchemaCache{}, paid(strings.Replace(line, `"fixes.two.Money"`, cash, 1), `"fixes.two.Cash"`))
	value := map[string]any{"amount": int64(250), "tax": 15}
	data, err := avro.Marshal(writer, map[string]any{"line": map[string]any{"price": value}, "paid": value})
	require.NoError(t, err)
	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	var got any
	require.NoError(t, avro.Unmarshal(resolved, data, &got))
	assert.Equal(t, map[string]any{"line": map[string]any{"price": map[string]any{"amount": int64(250)}}, "paid": value}, got)
}

// heldMoney returns a record whose fields f1, f2 and so on each hold a record
// of their own, which holds a version of fixes.held.Money. A version is what
// that has besides its amount. The types are parsed with caches, so that later
// ones name the earlier, or are put together with the constructors, so that
// each holds the next itself.
func heldMoney(t *testing.T, parsed bool, versions ...string) avro.Schema {
	t.Helper()
	caches := map[string]*avro.SchemaCache{}
	whole := &avro.SchemaCache{}
	names := make([]string, len(versions))
	fields := make([]*avro.Field, len(versions))
	for i, version := range versions {
		cache := caches[version]
		if cache == nil {
			cache = &avro.SchemaCache{}
			caches[version] = cache
			_, err := avro.ParseWithCache(`{"type":"record","name":"fixes.held.Money","fields":[{"name":"amount","type":"int"}`+version+`]}`, "", cache)
			require.NoError(t, err)
		}
		name := fmt.Sprintf("T%d", i+1)
		names[i] = fmt.Sprintf(`{"name":"f%d","type":"fixes.held.%s"}`, i+1, name)
		holder, err := avro.ParseWithCache(`{"type":"record","name":"fixes.held.`+name+`","fields":[{"name":"m","type":"fixes.held.Money"}]}`, "", cache)
		require.NoError(t, err)
		if !parsed {
			money := cache.Get("fixes.held.Money")
			if ref, ok := money.(*avro.RefSchema); ok {
				money = ref.Schema()
			}
			m, err := avro.NewField("m", money)
			require.NoError(t, err)
			holder, err = avro.NewRecordSchema(name, "fixes.held", []*avro.Field{m})
			require.NoError(t, err)
		}
		whole.Add("fixes.held."+name, holder)
		fields[i], err = avro.NewField(fmt.Sprintf("f%d", i+1), holder)
		require.NoError(t, err)
	}
	if !parsed {
		schema, err := avro.NewRecordSchema("Whole", "fixes.held", fields)
		require.NoError(t, err)
		return schema
	}
	schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.held.Whole","fields":[`+strings.Join(names, ",")+`]}`, "", whole)
	require.NoError(t, err)
	return schema
}

// Two schemas can hold the same versions of a type in other places, or one of
// them twice. The versions differ in a default or in a field's alias alone, so
// the canonical text is the same, and a Config gave the second schema the
// codecs of the first: a payment that leaves its currency out was written in
// that of another one, and a field was read through an alias that it lacks.
func TestFix_SchemasOfUnlikeVersionsShareNoCodec(t *testing.T) {
	const (
		nzd   = `,{"name":"currency","type":"string","default":"NZD"}`
		aud   = `,{"name":"currency","type":"string","default":"AUD"}`
		plain = `,{"name":"currency","type":"string"}`
		alias = `,{"name":"currency","type":"string","aliases":["cur"]}`
	)
	type held struct {
		M struct {
			Amount   int    `avro:"amount"`
			Currency string `avro:"cur"`
		} `avro:"m"`
	}
	type whole struct {
		F1 held `avro:"f1"`
		F2 held `avro:"f2"`
		F3 held `avro:"f3"`
	}
	// value gives each field an amount, and a currency if told to.
	value := func(versions []string, currency bool) map[string]any {
		v := map[string]any{}
		for i := range versions {
			money := map[string]any{"amount": i + 1}
			if currency {
				money["currency"] = fmt.Sprintf("C%d", i+1)
			}
			v[fmt.Sprintf("f%d", i+1)] = map[string]any{"m": money}
		}
		return v
	}
	marshal := func(t *testing.T, schema avro.Schema, v any) []byte {
		data, err := avro.Config{}.Freeze().Marshal(schema, v)
		require.NoError(t, err)
		return data
	}
	uses := map[string]func(t *testing.T, api avro.API, parsed bool, versions []string) string{
		"writing": func(t *testing.T, api avro.API, parsed bool, versions []string) string {
			data, err := api.Marshal(heldMoney(t, parsed, versions...), value(versions, false))
			return fmt.Sprintf("%q %v", data, err)
		},
		"reading": func(t *testing.T, api avro.API, parsed bool, versions []string) string {
			schema := heldMoney(t, parsed, versions...)
			var got whole
			err := api.Unmarshal(schema, marshal(t, schema, value(versions, true)), &got)
			return fmt.Sprintf("%+v %v", got, err)
		},
		"resolving": func(t *testing.T, api avro.API, parsed bool, versions []string) string {
			written := plain
			if versions[0] == nzd {
				written = ""
			}
			writer := heldMoney(t, parsed, slices.Repeat([]string{written}, len(versions))...)
			resolved, err := avro.NewSchemaCompatibility().Resolve(heldMoney(t, parsed, versions...), writer)
			if err != nil {
				return err.Error()
			}
			data := marshal(t, writer, value(versions, written != ""))
			var generic any
			require.NoError(t, api.Unmarshal(resolved, data, &generic))
			var got whole
			require.NoError(t, api.Unmarshal(resolved, data, &got))
			return fmt.Sprintf("%v %+v", generic, got)
		},
	}

	for _, pair := range [][2][]string{
		{{nzd, aud, nzd}, {nzd, aud, aud}},
		{{nzd, plain}, {plain, nzd}},
		{{nzd, nzd}, {nzd, plain}},
		{{plain, alias, plain}, {plain, alias, alias}},
		{{alias, plain, plain}, {plain, alias, plain}},
		{{alias, alias}, {alias, plain}},
	} {
		for name, use := range uses {
			for _, parsed := range []bool{true, false} {
				for first := range pair {
					t.Run(fmt.Sprintf("%s, parsed %v, %v after %v", name, parsed, pair[1-first], pair[first]), func(t *testing.T) {
						api := avro.Config{}.Freeze()
						use(t, api, parsed, pair[first])
						second := pair[1-first]
						assert.Equal(t, use(t, avro.Config{}.Freeze(), parsed, second), use(t, api, parsed, second))
					})
				}
			}
		}
	}
}

// A TypeConverter applies to a type that a schema holds itself, and not to a
// reference to one, such as a parsed schema has from the second use of a type
// on. A schema from Resolve holds enums and fixed types at every use. With one
// codec for both, or for a type and a reference to it, whether a value was
// converted came down to which of the two a Config had met first.
func TestFix_TypesAndReferencesShareNoCodec(t *testing.T) {
	order := func(name string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"`+name+`","aliases":["fixes.Purchase"],"fields":[
			{"name":"note","type":["null","string"],"default":null},
			{"name":"price","type":{"type":"fixed","name":"fixes.Money","size":2,"logicalType":"decimal","precision":4,"scale":2}},
			{"name":"tax","type":"fixes.Money"}]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	parsed := order("fixes.Order")
	resolved, err := avro.NewSchemaCompatibility().Resolve(parsed, order("fixes.Purchase"))
	require.NoError(t, err)
	price := parsed.(*avro.RecordSchema).Fields()[1].Type()
	tax := parsed.(*avro.RecordSchema).Fields()[2].Type()

	type read struct {
		schema avro.Schema
		data   []byte
		want   any
	}
	eleven, tenth := []byte{0x04, 0x4c}, big.NewRat(11, 10) // 11.00 and 1.10.
	for name, pair := range map[string][2]read{
		"a parsed schema and a resolved one": {
			{parsed, []byte{0, 0x04, 0x4c, 0x00, 0x6e}, map[string]any{"note": nil, "price": "11.00 EUR", "tax": tenth}},
			{resolved, []byte{0, 0x04, 0x4c, 0x00, 0x6e}, map[string]any{"note": nil, "price": "11.00 EUR", "tax": "1.10 EUR"}},
		},
		"a type and a reference to it": {{price, eleven, "11.00 EUR"}, {tax, eleven, big.NewRat(11, 1)}},
	} {
		for _, reads := range [][]read{{pair[0], pair[1]}, {pair[1], pair[0]}} {
			api := avro.Config{}.Freeze()
			api.RegisterTypeConverters(avro.TypeConversionFuncs{
				AvroType:        avro.Fixed,
				AvroLogicalType: avro.Decimal,
				DecoderTypeConversion: func(in any, _ avro.Schema) (any, error) {
					return in.(*big.Rat).FloatString(2) + " EUR", nil
				},
			})
			for i, read := range reads {
				var got any
				require.NoError(t, api.Unmarshal(read.schema, read.data, &got))
				assert.Equal(t, read.want, got, "%s, read %d", name, i)
			}
		}
	}
}

// A TypeConverter is given the schema of its value, and can go by a property
// that tells days from microseconds. Schemas that differ in nothing else shared
// their codecs, so a converter was given the schema that the Config had met
// first, and values were read and written by the wrong property.
func TestFix_ConvertersAreGivenTheSchemaOfTheirValue(t *testing.T) {
	const schema = `{"type":"record","name":"fixes.All","fields":[
		{"name":"int","type":{"type":"int"}},
		{"name":"null","type":{"type":"null"}},
		{"name":"array","type":{"type":"array","items":"int"}},
		{"name":"map","type":{"type":"map","values":"int"}},
		{"name":"union","type":["null",{"type":"long"}]},
		{"name":"enum","type":{"type":"enum","name":"fixes.Enum","symbols":["A"]}},
		{"name":"fixed","type":{"type":"fixed","name":"fixes.Fixed","size":1}},
		{"name":"date","type":{"type":"int","logicalType":"date"}}]}`
	value := map[string]any{
		"int": 1, "null": nil, "array": []any{1}, "map": map[string]any{"k": 1},
		"union": map[string]any{"long": 1}, "enum": "A", "fixed": [1]byte{1}, "date": time.Unix(0, 0).UTC(),
	}
	// use returns the schemas that the converters were given for a value, by the
	// schema itself and by a reference to it.
	use := func(api avro.API, text string) []string {
		var given []string
		note := func(in any, schema avro.Schema) (any, error) {
			text, err := json.Marshal(schema)
			given = append(given, string(text))
			return in, err
		}
		for _, typ := range []avro.Type{avro.Record, avro.Int, avro.Null, avro.Array, avro.Map, avro.Union, avro.Enum, avro.Fixed} {
			api.RegisterTypeConverters(avro.TypeConversionFuncs{AvroType: typ, DecoderTypeConversion: note, EncoderTypeConversion: note})
		}
		api.RegisterTypeConverters(avro.TypeConversionFuncs{
			AvroType: avro.Int, AvroLogicalType: avro.Date, DecoderTypeConversion: note, EncoderTypeConversion: note,
		})
		schema, err := avro.ParseWithCache(text, "", &avro.SchemaCache{})
		require.NoError(t, err)
		for _, schema := range []avro.Schema{schema, avro.NewRefSchema(schema.(*avro.RecordSchema))} {
			data, err := api.Marshal(schema, value)
			require.NoError(t, err)
			var got any
			require.NoError(t, api.Unmarshal(schema, data, &got))
		}
		return given
	}

	versions := []string{schema}
	for _, change := range [][2]string{
		{`"name":"fixes.All"`, `"owner":"a"`},
		{`"name":"fixes.All"`, `"doc":"a"`},
		{`"name":"fixes.All"`, `"aliases":["fixes.Old"]`},
		{`"name":"int"`, `"pii":true`},
		{`"name":"int"`, `"doc":"a"`},
		{`"name":"int"`, `"order":"descending"`},
		{`"type":"int"`, `"unit":"days"`},
		{`"type":"int"`, `"unit":1`},
		{`"type":"int"`, `"unit":"1"`},
		{`"type":"int"`, `"unit":0`},
		{`"type":"int"`, `"unit":-0.0`},
		{`"type":"int"`, `"unit":null`},
		{`"type":"int"`, `"unit":{"in":[null]}`},
		{`"type":"int"`, `"unit":{"in":[false]}`},
		{`"type":"int"`, `"logicalType":"fixes"`},
		{`"logicalType":"date"`, `"unit":"days"`},
		{`"type":"null"`, `"unit":"none"`},
		{`"type":"array"`, `"unit":"days"`},
		{`"type":"map"`, `"unit":"days"`},
		{`"type":"long"`, `"unit":"days"`},
		{`"name":"fixes.Enum"`, `"owner":"a"`},
		{`"name":"fixes.Enum"`, `"doc":"a"`},
		{`"name":"fixes.Enum"`, `"aliases":["fixes.Old"]`},
		{`"name":"fixes.Fixed"`, `"owner":"a"`},
		{`"name":"fixes.Fixed"`, `"aliases":["fixes.Old"]`},
	} {
		versions = append(versions, strings.Replace(schema, change[0], change[0]+","+change[1], 1))
	}
	want := make([][]string, len(versions))
	for i, version := range versions {
		want[i] = use(avro.Config{}.Freeze(), version)
		require.NotContains(t, want[:i], want[i], version)
	}

	forth, back := avro.Config{}.Freeze(), avro.Config{}.Freeze()
	for i, version := range versions {
		assert.Equal(t, want[i], use(forth, version), "after the versions before it: %s", version)
	}
	for i, version := range slices.Backward(versions) {
		assert.Equal(t, want[i], use(back, version), "after the versions behind it: %s", version)
	}
}

// A field keeps the bytes of its default, which stand in for a field that the
// writer lacks. Those that one Config had written with its type converters were
// then read by every other.
func TestFix_ConvertedDefaultsStayWithTheirConfig(t *testing.T) {
	record := func(more string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.Tagged","fields":[
			{"name":"id","type":"int"}`+more+`]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	reader := record(`,{"name":"tags","type":{"type":"array","items":"string"},"default":["new"]}`)
	converting := func(convert func(string) string) avro.API {
		api := avro.Config{}.Freeze()
		api.RegisterTypeConverters(avro.TypeConversionFuncs{
			AvroType:              avro.String,
			EncoderTypeConversion: func(in any, _ avro.Schema) (any, error) { return convert(in.(string)), nil },
		})
		return api
	}
	plain, upper, quoted := avro.Config{}.Freeze(), converting(strings.ToUpper), converting(strconv.Quote)
	want := map[avro.API]string{plain: "new", upper: "NEW", quoted: `"new"`}
	for _, order := range [][]avro.API{{plain, upper, quoted}, {upper, quoted, plain}, {quoted, plain, upper}} {
		resolved, err := avro.NewSchemaCompatibility().Resolve(reader, record(""))
		require.NoError(t, err)
		for _, api := range order {
			var got any
			require.NoError(t, api.Unmarshal(resolved, []byte{2}, &got))
			assert.Equal(t, map[string]any{"id": 1, "tags": []any{want[api]}}, got)
		}
	}
}

// Only a program can make a decimal with a scale below 0, and every codec
// refuses it. Its text left the scale out, as that of scale 0 does, so a Config
// that had met the one refused the other too.
func TestFix_DecimalsOfUnlikeScalesShareNoCodec(t *testing.T) {
	price := big.NewRat(5, 1)
	for name, tc := range map[string]struct {
		schema func(decimal avro.LogicalSchema) (avro.Schema, error)
		data   []byte
	}{
		"bytes": {
			func(decimal avro.LogicalSchema) (avro.Schema, error) {
				return avro.NewPrimitiveSchema(avro.Bytes, decimal), nil
			},
			[]byte{2, 5},
		},
		"fixed": {
			func(decimal avro.LogicalSchema) (avro.Schema, error) {
				return avro.NewFixedSchema("Price", "fixes", 1, decimal)
			},
			[]byte{5},
		},
	} {
		below, err := tc.schema(avro.NewDecimalLogicalSchema(2, -1))
		require.NoError(t, err)
		zero, err := tc.schema(avro.NewDecimalLogicalSchema(2, 0))
		require.NoError(t, err)

		api := avro.Config{}.Freeze()
		var got any
		require.ErrorContains(t, api.Unmarshal(below, tc.data, &got), "scale -1 is negative", name)
		_, err = api.Marshal(below, price)
		require.ErrorContains(t, err, "scale -1 is negative", name)

		assert.NoError(t, api.Unmarshal(zero, tc.data, &got), name)
		assert.Equal(t, price, got, name)
		data, err := api.Marshal(zero, price)
		assert.NoError(t, err, name)
		assert.Equal(t, tc.data, data, name)
	}
}

// deepSchema is a schema that nests records, and a value of it.
type deepSchema struct {
	text string
	data []byte
}

// deepSchemas returns schemas of n records. Each holds a list of the one before
// it, which it names, or holds the next one itself. The innermost holds an int.
func deepSchemas(n int) map[string]deepSchema {
	const innermost = `{"type":"record","name":"fixes.deep.R0","fields":[{"name":"n","type":"int"}]}`
	fields, data := []string{`{"name":"f0","type":` + innermost + `}`}, []byte{2}
	for i := 1; i < n; i++ {
		fields = append(fields, fmt.Sprintf(`{"name":"f%d","type":["null",{"type":"record","name":"fixes.deep.R%d","fields":[
			{"name":"r","type":{"type":"array","items":"fixes.deep.R%d"}}]}]}`, i, i, i-1))
		data = append(data, 2, 0)
	}
	var nested strings.Builder
	for i := n - 1; i > 0; i-- {
		fmt.Fprintf(&nested, `{"type":"record","name":"fixes.deep.R%d","fields":[{"name":"r","type":`, i)
	}
	nested.WriteString(innermost + strings.Repeat(`}]}`, n-1))
	return map[string]deepSchema{
		"named":  {`{"type":"record","name":"fixes.deep.Top","fields":[` + strings.Join(fields, ",") + `]}`, data},
		"nested": {nested.String(), []byte{2}},
	}
}

// To build the codecs of a schema, each record in it was found by a hash of
// all that it holds, and its text was copied once for each level around it. A
// schema of 100 KB, from a file's header or a registry, could take 46 seconds
// to read its first value, and one of 1 MB kept gigabytes. The work of each
// step here is counted by what it allocates.
func TestFix_DeepSchemasCostWhatTheirSizeCosts(t *testing.T) {
	for name, deep := range deepSchemas(400) {
		parse := func() avro.Schema {
			schema, err := avro.ParseWithCache(deep.text, "", &avro.SchemaCache{})
			require.NoError(t, err)
			return schema
		}
		read := func(schema avro.Schema, into any) error {
			return avro.Config{}.Freeze().Unmarshal(schema, deep.data, into)
		}
		writer := parse()
		var value any
		require.NoError(t, read(writer, &value))
		for step, do := range map[string]func(schema avro.Schema) error{
			"text":     func(schema avro.Schema) error { _ = schema.String(); return nil },
			"identity": func(schema avro.Schema) error { _ = schema.CacheFingerprint(); return nil },
			"JSON":     func(schema avro.Schema) error { _, err := json.Marshal(schema); return err },
			"reading":  func(schema avro.Schema) error { return read(schema, new(any)) },
			"writing": func(schema avro.Schema) error {
				_, err := avro.Config{}.Freeze().Marshal(schema, value)
				return err
			},
			"skipping": func(schema avro.Schema) error {
				return read(schema, new(struct {
					Other int `avro:"other"`
				}))
			},
			"resolving": func(schema avro.Schema) error {
				_, err := avro.NewSchemaCompatibility().Resolve(schema, writer)
				return err
			},
		} {
			// A schema keeps its identity, so each step has one of its own.
			schema := parse()
			var err error
			n := allocatedBy(func() { err = do(schema) })
			require.NoError(t, err, "%s: %s", name, step)
			t.Logf("%s, %d KiB: %s allocated %d KiB", name, len(deep.text)>>10, step, n>>10)
			assert.Less(t, n, uint64(8<<20), "%s: %s", name, step)
		}
	}
}

// A schema that is put together with the constructors can hold a type in two
// places. To find its codecs its text was made, which has the type in full at
// both. For records of 30 levels, that each hold the next one twice, that is a
// billion records.
func TestFix_TypesHeldTwiceAreLookedAtOnce(t *testing.T) {
	record, err := avro.NewRecordSchema("R0", "fixes.held.twice", nil)
	require.NoError(t, err)
	for i := range 20 {
		fields := make([]*avro.Field, 2)
		for j, name := range []string{"a", "b"} {
			fields[j], err = avro.NewField(name, record)
			require.NoError(t, err)
		}
		record, err = avro.NewRecordSchema(fmt.Sprintf("R%d", i+1), "fixes.held.twice", fields)
		require.NoError(t, err)
	}

	n := allocatedBy(func() { err = avro.Config{}.Freeze().Unmarshal(record, nil, &struct{}{}) })
	require.NoError(t, err)
	t.Logf("allocated %d KiB", n>>10)
	assert.Less(t, n, uint64(8<<20))
}

// A null inside the default of a record, an array or a map was held as a value
// of a private type, which no encoder knows. So a value without the field could
// not be written, nor read from a writer that lacks the field.
func TestFix_DefaultsHoldNulls(t *testing.T) {
	const address = `{"type":"record","name":"Address","fields":[
		{"name":"street","type":["null","string"],"default":null},{"name":"zip","type":"int","default":7}]}`
	for name, tc := range map[string]struct {
		typ, def string
		want     any
		data     []byte
	}{
		"a record":                 {address, `{"street":null}`, map[string]any{"street": nil, "zip": 7}, []byte{0, 14}},
		"a record with nulls left": {address, `{}`, map[string]any{"street": nil, "zip": 7}, []byte{0, 14}},
		"an array":                 {`{"type":"array","items":["null","int"]}`, `[null]`, []any{nil}, []byte{1, 2, 0, 0}},
		"a map":                    {`{"type":"map","values":["null","int"]}`, `{"k":null}`, map[string]any{"k": nil}, []byte{1, 6, 2, 'k', 0, 0}},
	} {
		parse := func(fields string) avro.Schema {
			schema, err := avro.ParseWithCache(`{"type":"record","name":"Order","fields":[`+fields+`]}`, "", &avro.SchemaCache{})
			require.NoError(t, err, name)
			return schema
		}
		schema := parse(fmt.Sprintf(`{"name":"f","type":%s,"default":%s}`, tc.typ, tc.def))
		assert.Equal(t, tc.want, schema.(*avro.RecordSchema).Fields()[0].Default(), name)

		for _, value := range []any{map[string]any{}, struct{}{}} {
			got, err := avro.Marshal(schema, value)
			assert.NoError(t, err, "%s, from a %T", name, value)
			assert.Equal(t, tc.data, got, "%s, from a %T", name, value)
		}

		resolved, err := avro.NewSchemaCompatibility().Resolve(schema, parse(""))
		require.NoError(t, err, name)
		var got any
		assert.NoError(t, avro.Unmarshal(resolved, nil, &got), name)
		assert.Equal(t, map[string]any{"f": tc.want}, got, name)
	}
}

// To find the type of a reader's union that reads a type of the writer's, each
// pair of the two was compared, and what came of it was kept. Two unions of
// 2000 types took gigabytes.
func TestFix_WideUnionsAreComparedByName(t *testing.T) {
	const wide = 2000
	types := make([]string, wide)
	for i := range types {
		types[i] = fmt.Sprintf(`{"type":"record","name":"fixes.wide.R%d","fields":[{"name":"n","type":"int"}]}`, i)
	}
	parse := func() avro.Schema {
		schema, err := avro.ParseWithCache("["+strings.Join(types, ",")+"]", "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	reader, writer := parse(), parse()

	var resolved avro.Schema
	var err error
	n := allocatedBy(func() { resolved, err = avro.NewSchemaCompatibility().Resolve(reader, writer) })
	require.NoError(t, err)
	assert.Equal(t, reader.String(), resolved.String())
	t.Logf("allocated %d KiB", n>>10)
	assert.Less(t, n, uint64(32<<20))
}

// Resolve compared the type that it takes of a reader's union with the writer's
// again, with all that both hold, and so at each level of unions within each
// other. A schema of 100 KB could take seconds.
func TestFix_UnionsWithinUnionsAreResolvedOnce(t *testing.T) {
	const levels = 500
	parse := func(leaf string) avro.Schema {
		text := strings.Repeat(`["null",{"type":"array","items":`, levels) + leaf + strings.Repeat(`}]`, levels)
		schema, err := avro.ParseWithCache(text, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	reader, writer := parse(`"long"`), parse(`"int"`)

	var err error
	n := allocatedBy(func() { _, err = avro.NewSchemaCompatibility().Resolve(reader, writer) })
	require.NoError(t, err)
	t.Logf("allocated %d KiB", n>>10)
	assert.Less(t, n, uint64(4<<20))
}

// textSymbol and appendedSymbol are symbols of an enum that write themselves.
type (
	textSymbol     struct{ symbol string }
	appendedSymbol struct{ textSymbol }
)

func (s textSymbol) MarshalText() ([]byte, error) { return []byte(s.symbol), nil }

func (s appendedSymbol) AppendText(b []byte) ([]byte, error) { return append(b, s.symbol...), nil }

// A symbol of an enum, and a type of a union, was looked for among all of them
// for each value. A program that writes again what it reads of a stranger's
// file, with the schema of the file, could take minutes for a megabyte of it.
func TestFix_SymbolsAndUnionTypesAreNotSearchedFor(t *testing.T) {
	const count, few, many = 2000, 10, 20_000
	enum := func(symbols int) string {
		names := make([]string, symbols)
		for i := range names {
			names[i] = fmt.Sprintf(`"S%d"`, i)
		}
		return `{"type":"enum","name":"fixes.many.Symbols","symbols":[` + strings.Join(names, ",") + `]}`
	}
	union := func(n int) string {
		types := make([]string, n)
		for i := range types {
			types[i] = fmt.Sprintf(`{"type":"fixed","name":"fixes.many.T%d","size":1}`, i)
		}
		return `[` + strings.Join(types, ",") + `]`
	}
	list := func(items string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"array","items":`+items+`}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	write := func(items string, value any) func() error {
		schema, values, api := list(items), slices.Repeat([]any{value}, count), avro.Config{}.Freeze()
		return func() error { _, err := api.Marshal(schema, values); return err }
	}
	fastest := func(do func() error) time.Duration {
		best := time.Duration(math.MaxInt64)
		for range 6 {
			start := time.Now()
			require.NoError(t, do())
			best = min(best, time.Since(start))
		}
		return best
	}

	for name, use := range map[string]func(n int) func() error{
		"writing a symbol":             func(n int) func() error { return write(enum(n), fmt.Sprintf("S%d", n-1)) },
		"writing a symbol as a text":   func(n int) func() error { return write(enum(n), textSymbol{fmt.Sprintf("S%d", n-1)}) },
		"writing a symbol into a text": func(n int) func() error { return write(enum(n), appendedSymbol{textSymbol{fmt.Sprintf("S%d", n-1)}}) },
		"writing a type of a union": func(n int) func() error {
			return write(union(n), map[string]any{fmt.Sprintf("fixes.many.T%d", n-1): [1]byte{7}})
		},
		"reading another enum's symbol": func(n int) func() error {
			resolved, err := avro.NewSchemaCompatibility().Resolve(list(enum(n)), list(enum(n-1)))
			require.NoError(t, err)
			data := append(longs(count), bytes.Repeat(longs(int64(n-2)), count)...)
			data = append(data, 0)
			api := avro.Config{}.Freeze()
			want := slices.Repeat([]string{fmt.Sprintf("S%d", n-2)}, count)
			return func() error {
				var got []string
				err := api.Unmarshal(resolved, data, &got)
				require.Equal(t, want, got)
				return err
			}
		},
	} {
		limit := 20*fastest(use(few)) + 5*time.Millisecond
		took := fastest(use(many))
		t.Logf("%s: %v, with %d names %v", name, took, few, limit)
		assert.Less(t, took, limit, name)
	}
}

// Reading a union into an interface built the decoder of its branch anew for
// each value, if the branch's type is not registered: a message of 1000 values
// did the work of 1000 first messages.
func TestFix_UnionIntoAnyBuildsItsDecodersOnce(t *testing.T) {
	var kinds strings.Builder
	for i := range 200 {
		fmt.Fprintf(&kinds, `,{"type":"record","name":"fixes.event.K%d","fields":[{"name":"n","type":"int"}]}`, i)
	}
	schema, err := avro.ParseWithCache(`{"type":"array","items":["null",
		{"type":"record","name":"fixes.event.Event","fields":[{"name":"kind","type":["null"`+kinds.String()+`]}]}]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	const count = 1000
	data := append(longs(count), bytes.Repeat(longs(1, 0), count)...)
	data = append(data, 0)

	var got any
	n := allocatedBy(func() { err = avro.Config{}.Freeze().Unmarshal(schema, data, &got) })
	require.NoError(t, err)
	want := map[string]any{"fixes.event.Event": map[string]any{"kind": nil}}
	assert.Equal(t, slices.Repeat([]any{want}, count), got)
	t.Logf("allocated %d KiB", n>>10)
	assert.Less(t, n, uint64(4<<20))
}

// Skipping a record took a step for each of its fields, also for those that
// take no bytes, and for each record around a single field. With a schema made
// for it, each byte of data then cost thousands of steps.
func TestFix_SkippingCostsWhatTheDataCosts(t *testing.T) {
	const count, wide = 20_000, 4000
	var nulls strings.Builder
	for i := range wide {
		fmt.Fprintf(&nulls, `{"name":"f%d","type":"null"},`, i)
	}
	data := append(longs(count), bytes.Repeat(longs(7), count)...)
	data = append(data, 0, 8)
	type noList struct {
		N int `avro:"n"`
	}
	type noFields struct {
		List []noList `avro:"list"`
		N    int      `avro:"n"`
	}
	fastest := func(item string, into func() any) time.Duration {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.skip.Top","fields":[
			{"name":"list","type":{"type":"array","items":`+item+`}},{"name":"n","type":"int"}]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		api := avro.Config{}.Freeze()
		best := time.Duration(math.MaxInt64)
		for range 6 {
			got := into()
			start := time.Now()
			require.NoError(t, api.Unmarshal(schema, data, got))
			best = min(best, time.Since(start))
			assert.EqualValues(t, 4, reflect.ValueOf(got).Elem().FieldByName("N").Int())
		}
		return best
	}

	for name, into := range map[string]func() any{
		"with no list":   func() any { return &noList{} },
		"with no fields": func() any { return &noFields{} },
	} {
		narrow := fastest(`{"type":"record","name":"fixes.skip.R","fields":[{"name":"n","type":"int"}]}`, into)
		limit := 20*narrow + 5*time.Millisecond
		for what, item := range map[string]string{
			"null fields":    `{"type":"record","name":"fixes.skip.R","fields":[` + nulls.String() + `{"name":"n","type":"int"}]}`,
			"nested records": deepSchemas(500)["nested"].text,
		} {
			took := fastest(item, into)
			t.Logf("%s, a struct %s: %v, a record of one field %v", what, name, took, narrow)
			assert.Less(t, took, limit, "%s, a struct %s, where a record of one field took %v", what, name, narrow)
		}
	}
}

// Under a schema that Resolve made, reading a record into a map took a step and
// an allocation for each of the writer's fields that the reader lacks, also for
// those that take no bytes.
func TestFix_ResolvedRecordsSkipOnlyWhatTakesBytes(t *testing.T) {
	const count = 1000
	list := func(fields string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"array","items":{"type":"record","name":"fixes.lacks.R","fields":[`+fields+`{"name":"n","type":"int"}]}}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	var nulls strings.Builder
	for i := range 4000 {
		fmt.Fprintf(&nulls, `{"name":"f%d","type":"null"},`, i)
	}
	resolved, err := avro.NewSchemaCompatibility().Resolve(list(""), list(nulls.String()))
	require.NoError(t, err)
	data := append(append(longs(count), bytes.Repeat(longs(7), count)...), 0)

	var got any
	n := allocatedBy(func() { err = avro.Config{}.Freeze().Unmarshal(resolved, data, &got) })
	require.NoError(t, err)
	assert.Equal(t, slices.Repeat([]any{map[string]any{"n": 7}}, count), got)
	t.Logf("allocated %d KiB", n>>10)
	assert.Less(t, n, uint64(8<<20))
}

// A record whose fields all take no bytes comes out of nothing, and so do the
// records within it. If each has two fields of the next, a schema of 2 KB
// stands for a billion of them, and reading one value, from no data, did not
// end. They count now as an array's elements that take no bytes do.
func TestFix_RecordsThatTakeNoBytesAreCounted(t *testing.T) {
	parse := func(levels int) avro.Schema {
		text := `{"type":"record","name":"fixes.empty.R0","fields":[]}`
		for i := range levels {
			text = fmt.Sprintf(`{"type":"record","name":"fixes.empty.R%d","fields":[{"name":"a","type":%s},{"name":"b","type":"fixes.empty.R%d"}]}`, i+1, text, i)
		}
		schema, err := avro.ParseWithCache(text, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}
	type tree struct {
		A *tree `avro:"a"`
		B *tree `avro:"b"`
	}
	// Other fields that take no bytes are no more than the schema says.
	var nulls strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&nulls, `,{"name":"f%d","type":"null"}`, i)
	}
	wide, err := avro.ParseWithCache(`{"type":"record","name":"fixes.empty.Wide","fields":[{"name":"f","type":"null"}`+nulls.String()+`]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	leaf := map[string]any{}
	one := map[string]any{"a": leaf, "b": leaf}
	for name, tc := range map[string]struct {
		read func(schema avro.Schema) (any, error)
		want any
	}{
		"into an interface": {
			read: func(schema avro.Schema) (got any, err error) {
				err = avro.Unmarshal(schema, nil, &got)
				return got, err
			},
			want: map[string]any{"a": one, "b": one},
		},
		"into a struct": {
			read: func(schema avro.Schema) (any, error) {
				var got tree
				err := avro.Unmarshal(schema, nil, &got)
				return got, err
			},
			want: tree{A: &tree{A: &tree{}, B: &tree{}}, B: &tree{A: &tree{}, B: &tree{}}},
		},
		"with ReadNext": {
			read: func(schema avro.Schema) (any, error) {
				r := avro.NewReader(nil, 0).Reset(nil)
				got := r.ReadNext(schema)
				return got, r.Error
			},
			want: map[string]any{"a": one, "b": one},
		},
	} {
		got, err := tc.read(parse(2))
		require.NoError(t, err, name)
		assert.Equal(t, tc.want, got, name)
		_, err = tc.read(parse(9))
		assert.NoError(t, err, name)
		_, err = tc.read(wide)
		assert.NoError(t, err, name)
		_, err = tc.read(parse(20))
		assert.ErrorContains(t, err, "take no bytes", name)
	}
}

// Compatible takes two records that it meets again inside themselves to fit.
// If they turned out not to, what it had found to fit on that ground stayed
// so. It then accepted a writer whose data lacks a field of the reader's, and
// Resolve read that field out of the data that follows, or took a branch of
// the reader's union that does not fit.
func TestFix_CompatibleForgetsWhatRestedOnAMisfit(t *testing.T) {
	parse := func(schema string) avro.Schema {
		parsed, err := avro.ParseWithCache(schema, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return parsed
	}
	page := func(top, box string) string {
		return `{"type":"record","name":"fixes.Page","fields":[{"name":"top","type":` + top + `},{"name":"box","type":` + box + `}]}`
	}
	const (
		// The first cannot read the writer's items, which have no price.
		items = `[{"type":"record","name":"fixes.v1.Item","fields":[
			{"name":"box","type":{"type":"record","name":"fixes.v1.Box","fields":[{"name":"items","type":{"type":"array","items":"fixes.v1.Item"}}]}},
			{"name":"price","type":"long"}]},
			{"type":"record","name":"fixes.v2.Item","fields":[{"name":"name","type":"string"}]}]`
		box2   = `{"type":"record","name":"fixes.v2.Box","fields":[{"name":"items","type":{"type":"array","items":"fixes.v2.Item"}}]}`
		items3 = `{"type":"record","name":"fixes.v3.Item","fields":[
			{"name":"box","type":{"type":"record","name":"fixes.v3.Box","fields":[{"name":"items","type":{"type":"array","items":"fixes.v3.Item"}}]}},
			{"name":"name","type":"string"}]}`
	)
	writer := parse(page(items3, `"fixes.v3.Box"`))
	item := map[string]any{"box": map[string]any{"items": []any{}}, "name": "tea"}
	data, err := avro.Marshal(writer, map[string]any{"top": item, "box": map[string]any{"items": []any{item, item}}})
	require.NoError(t, err)

	const want = "reader field price is missing in writer schema and has no default"
	reader := parse(page(items, `"fixes.v1.Box"`))
	assert.ErrorContains(t, avro.NewSchemaCompatibility().Compatible(reader, writer), want)
	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	if !assert.ErrorContains(t, err, want) {
		var got any
		err = avro.Unmarshal(resolved, data, &got)
		t.Errorf("decoded %v, %v", got, err)
	}

	reader = parse(page(items, `["fixes.v1.Box",`+box2+`]`))
	resolved, err = avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	var got any
	require.NoError(t, avro.Unmarshal(resolved, data, &got))
	tea := map[string]any{"name": "tea"}
	assert.Equal(t, map[string]any{"top": tea, "box": map[string]any{"items": []any{tea, tea}}}, got)
}

// nodeTree is a program's own schema of a tree. Its nodes are of several types,
// each called Node in a namespace of its own, and can hold any of them.
func nodeTree(types int) string {
	var define func(i int) string
	define = func(i int) string {
		held := make([]string, types)
		for j := range held {
			held[j] = fmt.Sprintf(`"fixes.v%d.Node"`, j)
		}
		if i+1 < types {
			held[i+1] = define(i + 1)
		}
		return fmt.Sprintf(`{"type":"record","name":"fixes.v%d.Node","fields":[{"name":"id","type":"int"},
			{"name":"next","type":["null",%s],"default":null}]}`, i, strings.Join(held, ","))
	}
	return define(0)
}

// nodeRing is a schema whose types are called Node too, but each holds the next
// one, and the last the first.
func nodeRing(types int) string {
	next := `"fixes.v0.Node"`
	for i := types - 1; i >= 0; i-- {
		next = fmt.Sprintf(`{"type":"record","name":"fixes.v%d.Node","fields":[{"name":"id","type":"int"},{"name":"next","type":%s}]}`, i, next)
	}
	return next
}

// nodeChain is a stranger's schema. Its records are called Node as well, and
// each holds the one before. The first holds the last. id is the type of their
// field of that name.
func nodeChain(records int, id string) string {
	var others strings.Builder
	last := "fixes.a"
	for i := range records {
		this := fmt.Sprintf("fixes.a%d", i)
		fmt.Fprintf(&others, `,{"type":"record","name":"%s.Node","fields":[{"name":"id","type":"%s"},{"name":"next","type":"%s.Node"}]}`, this, id, last)
		last = this
	}
	return fmt.Sprintf(`{"type":"record","name":"fixes.a.Node","fields":[{"name":"others","type":["null"%s]},
		{"name":"id","type":"%s"},{"name":"next","type":"%s.Node"}]}`, others.String(), id, last)
}

// Compatible went from one pair of types to the next by calls within calls. A
// stranger's schema of 3 MB, in which each record holds the one before, can lead
// through a million pairs with 40 types, which is more than the stack takes.
func TestFix_CompatibleGoesNoDeeperThanTheText(t *testing.T) {
	for name, reader := range map[string]string{"tree": nodeTree(40), "ring": nodeRing(40)} {
		t.Run(name, func(t *testing.T) {
			inChild(t, func() {
				debug.SetMaxStack(16 << 20)
				writer := avro.MustParse(nodeChain(2000, "int"))
				if err := avro.NewSchemaCompatibility().Compatible(avro.MustParse(reader), writer); err != nil {
					childFail(err.Error())
				}
			})
		})
	}
}

// countedInt is an int that counts how often it is looked at.
type countedInt struct {
	avro.Schema

	looks *int
}

func (c countedInt) Type() avro.Type {
	*c.looks++
	return c.Schema.Type()
}

// A record of the writer's may fit each type of the reader's union that has its
// short name, as the envelopes have that Debezium writes for unlike tables. Most
// often the first of them does, so there is no need to compare it with the
// others. To compare a writer's schema of 1 MB with all of 20 types that hold
// each other took 5 s and 800 MB.
func TestFix_TypesOfOneShortNameAreComparedInTurn(t *testing.T) {
	envelopes := func(namespace string, types int, id string) string {
		text := make([]string, types)
		for i := range text {
			text[i] = fmt.Sprintf(`{"type":"record","name":"fixes.%s%d.Envelope","fields":[{"name":"id","type":"%s"}]}`, namespace, i, id)
		}
		return "[" + strings.Join(text, ",") + "]"
	}
	const records, counted = 200, "fixes.Counted"
	for name, tc := range map[string]struct {
		reader func(types int) string
		writer string
	}{
		"beside each other": {func(types int) string { return envelopes("v", types, "int") }, envelopes("a", records, counted)},
		"in each other":     {nodeTree, nodeChain(records, counted)},
	} {
		var looks int
		cache := &avro.SchemaCache{}
		cache.Add(counted, countedInt{Schema: avro.NewPrimitiveSchema(avro.Int, nil), looks: &looks})
		writer, err := avro.ParseWithCache(tc.writer, "", cache)
		require.NoError(t, err, name)
		compare := func(types int) int {
			reader, err := avro.ParseWithCache(tc.reader(types), "", &avro.SchemaCache{})
			require.NoError(t, err, name)
			looks = 0
			require.NoError(t, avro.NewSchemaCompatibility().Compatible(reader, writer), name)
			_, err = avro.NewSchemaCompatibility().Resolve(reader, writer)
			require.NoError(t, err, name)
			return looks
		}
		one, twenty := compare(1), compare(20)
		t.Logf("%s: looked at %d times with one type, and %d with 20", name, one, twenty)
		assert.Less(t, twenty, 2*one, name)
	}
}

// Compatible looked for each field of the reader in the writer, and Resolve
// for each field of the writer in the reader. With aliases these can differ: a
// field that got nothing of the writer's and has no default was then read out
// of the data that follows, and a renamed field took its old name's value from
// a writer that writes both.
func TestFix_FieldAliasesAreResolvedOneWay(t *testing.T) {
	record := func(fields string) avro.Schema {
		parsed, err := avro.ParseWithCache(`{"type":"record","name":"fixes.Renamed","fields":[`+fields+`]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return parsed
	}
	const (
		renamed = `{"name":"total","type":"long","aliases":["amount"]}`
		amount  = `{"name":"amount","type":"long"}`
		total   = `{"name":"total","type":"long"}`
		text    = `{"name":"amount","type":"string"}`
		note    = `,{"name":"note","type":"string"}`

		missing = "reader field amount is missing in writer schema and has no default"
		misfit  = "reader schema long not compatible with writer schema string"
	)
	for _, tc := range []struct {
		name, reader, writer string
		value                map[string]any
		want                 any // Or the error, a string.
	}{
		{"another field has the alias as its name", renamed + `,` + amount, amount + note, map[string]any{"amount": int64(7), "note": "x"}, missing},
		{
			"another field has the alias as its name, and a default", renamed + `,{"name":"amount","type":"long","default":1}`, amount + note,
			map[string]any{"amount": int64(7), "note": "x"},
			map[string]any{"total": int64(7), "amount": int64(1)},
		},
		{"the writer has both, the old one last", renamed, total + `,` + amount, map[string]any{"total": int64(1), "amount": int64(2)}, map[string]any{"total": int64(1)}},
		{"the writer has both, the old one first", renamed, amount + `,` + total, map[string]any{"total": int64(1), "amount": int64(2)}, map[string]any{"total": int64(1)}},
		{"the writer has both, the old one of another type", renamed, total + `,` + text, map[string]any{"total": int64(1), "amount": "two"}, map[string]any{"total": int64(1)}},
		{"the writer has the old one", renamed, amount, map[string]any{"amount": int64(2)}, map[string]any{"total": int64(2)}},
		{
			"the writer has two old ones, one of another type", `{"name":"total","type":"long","aliases":["sum","amount"]}`, `{"name":"sum","type":"long"},` + text,
			map[string]any{"sum": int64(1), "amount": "two"},
			misfit,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, writer := record(tc.reader), record(tc.writer)
			data, err := avro.Marshal(writer, tc.value)
			require.NoError(t, err)
			err = avro.NewSchemaCompatibility().Compatible(reader, writer)
			resolved, resolveErr := avro.NewSchemaCompatibility().Resolve(reader, writer)
			if want, ok := tc.want.(string); ok {
				assert.ErrorContains(t, err, want)
				if !assert.ErrorContains(t, resolveErr, want) && resolveErr == nil {
					var got any
					err = avro.Unmarshal(resolved, data, &got)
					t.Errorf("decoded %v, %v", got, err)
				}
				return
			}
			assert.NoError(t, err)
			require.NoError(t, resolveErr)
			var got any
			require.NoError(t, avro.Unmarshal(resolved, data, &got))
			assert.Equal(t, tc.want, got)
		})
	}
}

// nestedDefaults returns the text of a record of n levels. Each has two fields
// of the level below it, whose defaults leave everything out.
func nestedDefaults(n int) string {
	text := `{"type":"record","name":"fixes.twice.R0","fields":[{"name":"n","type":"int","default":7}]}`
	for i := range n {
		text = fmt.Sprintf(`{"type":"record","name":"fixes.twice.R%d","fields":[
			{"name":"a","type":%s,"default":{}},{"name":"b","type":"fixes.twice.R%d","default":{}}]}`, i+1, text, i)
	}
	return text
}

// The default of a record takes over the defaults of the fields that it leaves
// out, and each name takes over the namespace around it. So a short text can
// stand for a huge schema: one of 4 KB did not finish parsing, and one of 100
// KB took 2.6 GB.
func TestFix_SchemaThatStandsForTooMuchIsRefused(t *testing.T) {
	const count = 1000
	repeat := func(format string) string {
		var sb strings.Builder
		for i := range count {
			fmt.Fprintf(&sb, format, i)
		}
		return sb.String()
	}
	// many returns a record with a default of many records of the given fields,
	// each of which leaves its fields out.
	many := func(fields string) string {
		return `{"type":"record","name":"fixes.Many","fields":[
			{"name":"one","type":{"type":"record","name":"fixes.One","fields":[` + fields + `]}},
			{"name":"all","type":{"type":"array","items":"fixes.One"},"default":[{}` + strings.Repeat(`,{}`, count) + `]}]}`
	}
	long := strings.Repeat("n", 64<<10)
	// within returns a record with the given fields and a long namespace.
	within := func(more, fields string) string {
		return `{"type":"record","name":"R","namespace":"` + long + `",` + more + `"fields":[{"name":"f","type":"int"}` + fields + `]}`
	}
	for name, text := range map[string]string{
		"defaults within defaults":        nestedDefaults(20),
		"many defaults":                   many(`{"name":"f","type":"int","default":0}` + repeat(`,{"name":"f%d","type":"int","default":0}`)),
		"defaults of a long name":         many(`{"name":"` + long + `","type":"int","default":0}`),
		"defaults of a long text":         many(`{"name":"f","type":"string","default":"` + long + `"}`),
		"defaults with a key of no field": many(`{"name":"f","type":{"type":"record","name":"fixes.None","fields":[]},"default":{"` + long + `":0}}`),
		"aliases":                         within(`"aliases":["a"`+repeat(`,"a%d"`)+`],`, ""),
		"fixed types":                     within("", repeat(`,{"name":"f%[1]d","type":{"type":"fixed","name":"t%[1]d","size":1}}`)),
		"enums":                           within("", repeat(`,{"name":"f%[1]d","type":{"type":"enum","name":"t%[1]d","symbols":["A"]}}`)),
		"records":                         within("", repeat(`,{"name":"f%[1]d","type":{"type":"record","name":"t%[1]d","fields":[]}}`)),
		"references":                      within("", repeat(`,{"name":"f%d","type":["null","R"]}`)),
	} {
		var err error
		n := allocatedBy(func() { _, err = avro.ParseWithCache(text, "", &avro.SchemaCache{}) })
		t.Logf("%s: %d KiB of text allocated %d KiB", name, len(text)>>10, n>>10)
		assert.ErrorContains(t, err, "take too much when written in full", name)
		assert.Less(t, n, uint64(96<<20), name)
	}

	schema, err := avro.ParseWithCache(nestedDefaults(10), "", &avro.SchemaCache{})
	require.NoError(t, err)
	def := schema.(*avro.RecordSchema).Fields()[1].Default()
	for range 9 {
		def = def.(map[string]any)["b"]
	}
	assert.Equal(t, map[string]any{"n": 7}, def)
}

// The default of a record that leaves out a field of bytes, or of a fixed, was
// refused, though that field has a default.
func TestFix_RecordDefaultTakesOverBytes(t *testing.T) {
	schema, err := avro.ParseWithCache(`{"type":"record","name":"fixes.Outer","fields":[{"name":"r","default":{},"type":
		{"type":"record","name":"fixes.Inner","fields":[
			{"name":"b","type":"bytes","default":"\u00ff"},
			{"name":"f","type":{"type":"fixed","name":"fixes.Two","size":2},"default":"\u0001\u0002"},
			{"name":"s","type":"string","default":"s"}]}}]}`, "", &avro.SchemaCache{})
	require.NoError(t, err)
	for _, v := range []any{map[string]any{}, struct{}{}} {
		data, err := avro.Marshal(schema, v)
		require.NoError(t, err)
		assert.Equal(t, []byte{2, 0xff, 1, 2, 2, 's'}, data)
	}
}
