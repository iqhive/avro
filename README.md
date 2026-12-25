<picture>
  <source media="(prefers-color-scheme: dark)" srcset="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec&mode=dark">
  <source media="(prefers-color-scheme: light)" srcset="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec">
  <img alt="Logo" src="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec">
</picture>

[![Go Report Card](https://goreportcard.com/badge/github.com/iqhive/avro/v2)](https://goreportcard.com/report/github.com/iqhive/avro/v2)
[![Build Status](https://github.com/iqhive/avro/actions/workflows/test.yml/badge.svg)](https://github.com/iqhive/avro/actions)
[![Go Reference](https://pkg.go.dev/badge/github.com/iqhive/avro/v2.svg)](https://pkg.go.dev/github.com/iqhive/avro/v2)
[![GitHub release](https://img.shields.io/github/release/iqhive/avro.svg)](https://github.com/iqhive/avro/releases)
[![GitHub license](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/iqhive/avro/blob/main/LICENCE)

A fast Go avro codec

---

## iqhive/avro

This is iqhive's fork of [hamba/avro](https://github.com/hamba/avro), which was archived in January 2026. It carries every change made in [iskorotkov/avro](https://github.com/iskorotkov/avro), the most active maintained fork, plus fixes of its own.

- The module path is `github.com/iqhive/avro/v2`. Moving from hamba/avro or iskorotkov/avro means changing the import paths.
- iskorotkov/avro's main branch is merged into this repository's `iskorotkov` branch every day. Once a week, what that branch brings in is tested and reviewed, and merged into `main` when the review finds no new bugs or security issues.

Fixed in iqhive/avro (each has a regression test, most in `fork_fixes_test.go`):

- **Memory safety**
  - A union decoded into a value-held struct or `UnionConverter` wrote through the struct's first field as a pointer.
  - A `null` decoded into a reused slice left its length over a nil array.
  - A union decoded into `any` through a registered pointer type hid a pointer from the garbage collector.
  - Type converter results were stored unchecked.
  - The encoder read a struct under a bytes decimal schema as a `big.Rat`, past its end.
- **Crashes**
  - Deep data for a recursive schema, a self-referential Go value, `type P *P` and recursive schema resolution overflowed the stack. `Config.MaxDepth` (default 10000) now bounds records, arrays and maps.
  - Encoding a nil `*big.Rat` or a missing field with a `null` union default, `Unmarshal` into `nil`, and a `UnionConverter` whose `ToAny` returned nil all panicked.
  - A Go `any` holding its own address overflowed the stack on encode and decode.
- **Denial of service**
  - Array and map block counts no longer drive allocation before the data arrives, and a map with `TextUnmarshaler` keys stops at its first error.
  - `fixed` sizes are capped at 16 MiB and decimal precision at 1000, PostgreSQL's maximum. A hostile schema could demand a terabyte, or unbounded work for every value.
  - After a read error, a union no longer decodes its first branch, which could walk a recursive schema all the way to `Config.MaxDepth`.
  - Arrays of elements that take no bytes (`null`, empty records, zero-size `fixed`) could allocate without bound from five bytes, and skipping one could spin for centuries. A value may now hold 8 per byte plus a shared slack of 1024; this library writes them in blocks of at most 8, and a Java or Python block reads back up to 1040.
  - OCF blocks of records that take no bytes are bounded the same way, and so are such records within a record: a schema of 2 KB could hold a billion of them in a value of no bytes.
  - An error in deeply nested data keeps only the 32 levels nearest its cause, instead of copying the message at every level.
  - An `int` or `long` default of many digits took time quadratic in them to check: a 1 MB schema took more than a second to parse.
  - To build the codecs of a schema, or its JSON, each of its records was hashed and copied once for each level around it. A schema of 100 KB, from a container file or a registry, could take 46 seconds to read its first value, and one of 1 MB kept gigabytes. To read into a struct, the time and the memory now grow in step with the schema. Into an `any`, a value can [still take more](SECURITY.md#what-a-schema-can-cost).
  - A schema of 4 KB whose defaults hold each other many times over did not finish parsing, and one of 100 KB could take 2.6 GB. The parser now refuses a schema that takes more than 16 MiB, and 8 bytes for each byte of its text, with every name and default written in full. Each value in a default counts 64 bytes more.
  - A union decoded into `any` built the decoder of its branch again for each value, unless the branch's type is registered. Skipping a record took a step for each of its fields that take no bytes. Writing a symbol of an enum, or a value of a union, took a step for each name before it in the schema.
- **Silent data loss**
  - Truncated input decoded without error, oversized integers wrapped, and `big.Rat` values decoded as 0.
  - Reused slices, maps, unions and converters kept the previous message's values.
  - Appending to a decoded `[]byte` overwrote the values decoded after it.
  - Pre-1970 dates with a time of day were a day late, negative decimals rounded away from zero, and fixed decimals accepted a precision their size cannot hold.
  - Defaults that failed to decode were dropped, and numeric defaults went through float64, which corrupted large longs.
  - An `int` or `long` default with a long mantissa, such as `0.` and a million zeros then `1e1000001`, was read as 0, since float64 parsing stops reading digits early.
  - Codecs were cached without regard to field defaults, aliases or enum defaults, so schemas differing only there shared the wrong codec. So did two schemas that hold the same versions of a type in different places: a payment with no currency could be written in the default currency of another one.
  - Where two schemas differ only in docs or properties, a type converter was given the one that the `Config` had met first, for the values of both. A converter that goes by a property could then read and write values wrongly. The default for a field that the writer lacks could be one that another `Config`'s converters had written.
  - Data decoded with a schema from `SchemaCompatibility.Resolve` could come out wrong with no error, because a `Config` reused the codec of another resolved schema. It happened with two versions of a reader for one Go type, where one lacks a field that the writer has. It also happened with two versions of a writer's type that the decoded schema only names: a field of another schema, for example, or a record in a Go field of an interface type.
  - `Compatible` and `Resolve` judged two versions of a type in one schema by the first alone when only a default or an alias tells them apart. A writer that suited only the first was accepted, and its data decoded into wrong values.
  - `Compatible` and `Resolve` accepted some writers that do not fit a reader with recursive types and a union of types that share a name. They also accepted a writer that lacks a field, if an alias of that field is the name of another, which the writer has. One of the two was then read out of the data that follows.
  - Under schema resolution, a renamed field took the value of its old name from a writer that writes both.
  - `Decoder.Decode` returned `io.EOF` when its reader failed between values, and an OCF block with fewer records than it claimed read as the end of the file.
  - `gen` and `avrogen` merged records or enums sharing a short name across namespaces; they now fail. They also kept the first of two unlike definitions of a type, which schemas generated together can hold, and that fails now too.
  - A `time.Time` or `time.Duration` under a union of several types for it went to whichever was registered first. Beside a date a `time.Time` lost its time of day, and beside a type in milliseconds both lost their microseconds. It now goes to the type that keeps the most of it (see [Unions](#unions)).
  - Under schema resolution, a field missing from the Go struct was skipped in the reader's shape, misreading the fields after it.
  - Parsing a schema into a shared cache rewrote schemas earlier parses had returned, racing with their users; such a schema could stop parsing on its own. An OCF header could do it to the application's schemas.
  - A container file, read or appended to, and a schema from a registry could replace one of the application's types by defining another of the same name: schemas parsed later took that definition, with no error. A file did it even when it was refused. Each OCF decoder and each registry client now has a schema cache of its own, unless `ocf.WithDecoderSchemaCache` or `registry.WithSchemaCache` gives it one.
  - A schema that met one name with two different definitions, such as its own type and one inside a cached type it names, was accepted, so its String disagreed with its own tree. It is now refused.
  - A reader error returned together with data was dropped, so a stream cut by a failure could read as complete.
  - `gen.Generator.Reset` kept the enum types, so a reused generator wrote a later schema's enum with an earlier schema's symbols.
- **Schema registry client**
  - Subjects were not escaped in request paths, so `DeleteSubject("../config")` hit the global configuration. Empty payloads were refused as too short.
  - Schema references were dropped. A type from another subject was unknown, or was the version that the program had read last, and messages then decoded into wrong values with no error. Each schema is now built from the versions that it references, nested ones included. It is refused when it would hold two versions of a type, unless they differ only in docs, defaults, aliases, a field's sort order and other properties. A logical type, its precision and its scale count, though such versions can encode alike.
- **Single-object encoding**
  - The decoders and the memory schema store now also accept Java's fingerprint for schemas with logical types. The fingerprint written is unchanged.
  - Java's fingerprint for a schema holding an error record was refused: Java writes such a record as `record` in the form it hashes.
- **Other**
  - Varints with bits past the type's width read as wrapped values, and skipping accepted over-long varints.
  - Skipping a `null` field failed, and a map record's union default was looked up by type instead of name.
  - The fixed-to-`uint64` codec raced under concurrent use.
  - Reader errors inside a string, bytes, fixed, float, double or boolean were reported as truncated input.
  - The OCF decoder could not read records that take no bytes, and data left after a block's last record is now an error, as in Java.
  - The OCF decoder, and the encoder when appending to a file, reported a reader error or a cut outside a block's data as an invalid block. A failed read or a cut file looked like a corrupt one.
  - The OCF header was read and written with the records' config, so with a `Config.TagKey` other than `avro`, or a `Config.MaxDepth` of 1, no container file could be written or opened.
  - `ocf.NewEncoderWithSchema` wrote a header that named a type and did not define it, for a schema taken from a cache or out of another schema. No other program could read the file. The header now defines every type.
  - Code generated with encoders panicked as its package started, where a record within another named a type defined outside it, such as an enum or the record around it.
  - The default of a record was refused if it leaves out a field of `bytes` or `fixed`, though that field has a default of its own. A default with a null inside it, such as `{"street": null}`, failed when it was used.
  - One value that failed to encode broke an `Encoder` or `ocf.Encoder` for every later value; it now fails only itself.
  - A Go `int` past 32 bits under a union with both `int` and `long` could not be encoded; it now takes the long branch.
  - A pointer to an integer or to a `time.Time`, such as a `*int`, under a union other than `["null", T]` could not be encoded, nor could a named integer type or a `uint8`, `uint16` or `uint32` under any union. A nil pointer now takes the null branch.
  - Still not supported: a pointer to any other type under a union with more than one non-null branch is refused, and such a union cannot be decoded into a typed Go integer or a `time.Time`; decode it into `any`.
  - A decimal schema built in Go with a precision past 1000, a negative scale or a scale past its precision is now refused where it is used, as a parsed one is.

## Why this fork?

`hamba/avro` was archived in January 2026 and will receive no further updates or bug fixes. There is no other actively maintained Go Avro library that matches its performance. This fork exists to keep the library maintained, fix bugs, and improve it further.

Unresolved issues from hamba/avro are tracked in [ISSUES.md](./ISSUES.md).

## Changes since fork

- **Feature:** added Avro 1.12 nanosecond-precision timestamp logical types (`timestamp-nanos`, `local-timestamp-nanos`)
- **Bug fix:** timestamp encoders return an error when the value does not fit the `long` range of the schema precision instead of silently wrapping
- **Bug fix:** corrected `local-timestamp-*` decoding to reinterpret wall-clock components in the local zone instead of subtracting the zone offset, fixing values around DST transitions
- **Bug fix:** `time.Duration` values are now rejected for `local-timestamp-*` schemas instead of being silently encoded as raw nanoseconds
- **Bug fix:** registered missing logical types for local timestamps (`local-timestamp-millis`, `local-timestamp-micros`), which caused decoding errors
- **Bug fix:** fixed enum type duplication in Go code generation (`avrogen`)
- **Go 1.26+ required:** minimum Go version raised to 1.26; codebase updated to use latest Go idioms
- **CI updated:** tested on Go 1.26 and 1.27; tools (golangci-lint, gotestsum) pinned via `go.mod` `tool` directive
- **19.5% decode speedup on internally used benchmark:** optimized inlining and bounds checks in number parsing; iskorotkov/avro now decodes at 118.6 ns/op vs hamba/avro's 147.3 ns/op (Apple M4 Pro, zero allocations)

## How to migrate from hamba/avro?

You have 2 options:

1. Use `replace` directive in `go.mod` and replace hamba/avro with this library. Only 1 file needs to be changed.
2. Replace hamba/avro with iskorotkov/avro in `go.mod`, then rewrite imports in all Go files from hamba/avro to iskorotkov/avro. A lot of files must be updated, but it is a cleaner approach and can be automated with bash script or LLM.

## Overview

Install with:

```shell
go get github.com/iqhive/avro/v2
```

**Note:** This project has renamed the default branch from `master` to `main`. You will need to update your local environment.

## Usage

```go
type SimpleRecord struct {
	A int64  `avro:"a"`
	B string `avro:"b"`
}

schema, err := avro.Parse(`{
    "type": "record",
    "name": "simple",
    "namespace": "org.iskorotkov.avro",
    "fields" : [
        {"name": "a", "type": "long"},
        {"name": "b", "type": "string"}
    ]
}`)
if err != nil {
	log.Fatal(err)
}

in := SimpleRecord{A: 27, B: "foo"}

data, err := avro.Marshal(schema, in)
if err != nil {
	log.Fatal(err)
}

fmt.Println(data)
// Outputs: [54 6 102 111 111]

out := SimpleRecord{}
err = avro.Unmarshal(schema, data, &out)
if err != nil {
	log.Fatal(err)
}

fmt.Println(out)
// Outputs: {27 foo}
```

More examples in the [godoc](https://pkg.go.dev/github.com/iqhive/avro/v2).

### Types Conversions

| Avro                          | Go Struct                                                  | Go Interface             |
| ----------------------------- | ---------------------------------------------------------- | ------------------------ |
| `null`                        | `nil`                                                      | `nil`                    |
| `boolean`                     | `bool`                                                     | `bool`                   |
| `bytes`                       | `[]byte`                                                   | `[]byte`                 |
| `float`                       | `float32`                                                  | `float32`                |
| `double`                      | `float64`                                                  | `float64`                |
| `long`                        | `int`\*, `int64`, `uint32`\**                              | `int`, `int64`, `uint32` |
| `int`                         | `int`\*, `int32`, `int16`, `int8`, `uint8`\**, `uint16`\** | `int`, `uint8`, `uint16` |
| `fixed`                       | `uint64`                                                   | `uint64`                 |
| `string`                      | `string`                                                   | `string`                 |
| `array`                       | `[]T`                                                      | `[]any`                  |
| `enum`                        | `string`                                                   | `string`                 |
| `fixed`                       | `[n]byte`                                                  | `[n]byte`                |
| `map`                         | `map[string]T{}`                                           | `map[string]any`         |
| `record`                      | `struct`                                                   | `map[string]any`         |
| `union`                       | *see below*                                                | *see below*              |
| `int.date`                    | `time.Time`                                                | `time.Time`              |
| `int.time-millis`             | `time.Duration`                                            | `time.Duration`          |
| `long.time-micros`            | `time.Duration`                                            | `time.Duration`          |
| `long.timestamp-millis`       | `time.Time`                                                | `time.Time`              |
| `long.timestamp-micros`       | `time.Time`                                                | `time.Time`              |
| `long.timestamp-nanos`        | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-millis` | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-micros` | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-nanos`  | `time.Time`                                                | `time.Time`              |
| `bytes.decimal`               | `*big.Rat`                                                 | `*big.Rat`               |
| `fixed.decimal`               | `*big.Rat`                                                 | `*big.Rat`               |
| `string.uuid`                 | `string`                                                   | `string`                 |

\* Please note that the size of the Go type `int` is platform dependent. Decoding an Avro `long` into a Go `int` is
only allowed on 64-bit platforms and will result in an error on 32-bit platforms. Encoding a Go `int` as an Avro `int`
is an error when the value does not fit 32 bits.

\** A value that does not fit the Go type is an error, not a wrapped value: a *negative* Avro `int = -100` decoded
into a `uint16`, or `int = 256` decoded into a `uint8`, fails. (iqhive/avro; hamba/avro wrapped such values silently.)

Decoding into a value that already holds data overwrites what the data names. A map keeps the entries the new data
does not name and decodes each one it names as a new value, as `encoding/json` does; a slice, including one decoded
from an empty array, holds exactly the new elements; and struct fields the schema does not name are left as they were.

#### Unions

The following union types are accepted: `map[string]any`, `*T` and `any`.

* **map[string]any:** If the union value is `nil`, a `nil` map will be en/decoded.
When a non-`nil` union value is encountered, a single key is en/decoded. The key is the avro
type name, or schema full name in the case of a named schema (enum, fixed or record).
* ***T:** This is allowed in a "nullable" union. A nullable union is defined as a two schema union,
with one of the types being `null` (ie. `["null", "string"]` or `["string", "null"]`), in this case
a `*T` is allowed, with `T` matching the conversion table above. In the case of a slice, the slice can be used
directly. A struct held by value (`T` rather than `*T`, for a record or a `time.Time`) is decoded in place, and a
`null` leaves its zero value.
* ***struct{}:** implementing the `UnionConverter` interface:

```go
// UnionConverter to handle Avro Union's in a type-safe way
type UnionConverter interface {
    // FromAny payload decode into any of the mentioned types in the Union.
    FromAny(payload any) error
    // ToAny from the Union struct
    ToAny() (any, error)
}

// for example:
const Schema = `{"name": "Payload", "type": "record", "fields": [{"name": "union", "type": ["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]}]}`

type Payload struct {
    Union *UnionRecord `avro:"union"`
}

type UnionRecord struct {
    Int  *int
    Test *TestRecord
}

func (u *UnionRecord) ToAny() (any, error) {
    if u.Int != nil {
        return u.Int, nil
    } else if u.Test != nil {
        return u.Test, nil
    }

    return nil, errors.New("no value to encode")
}

func (u *UnionRecord) FromAny(payload any) error {
    switch t := payload.(type) {
    case int:
        u.Int = &t
    case TestRecord:
        u.Test = &t
    default:
        return errors.New("unknown type during decode of union")
    }

    return nil
}

type TestRecord struct {
    A int64  `avro:"a"`
    B string `avro:"b"`
}
```

Note due to way Go checks if some type implements these interface, the type used *must* be a pointer as the interface methods *must*
be implemented with pointer receivers.

* **any:** An `interface` can be provided and the type or name resolved. Primitive types
are pre-registered, but named types, maps and slices will need to be registered with the `Register` function.
In the case of arrays and maps the enclosed schema type or name is postfix to the type with a `:` separator,
e.g `"map:string"`. Behavior when a type cannot be resolved will depend on your chosen configuation options:
 	* !Config.UnionResolutionError && !Config.PartialUnionTypeResolution: the map type above is used
 	* Config.UnionResolutionError && !Config.PartialUnionTypeResolution: an error is returned
 	* !Config.UnionResolutionError && Config.PartialUnionTypeResolution: any registered type will get resolved while any unregistered type will fallback to the map type above.
 	* Config.UnionResolutionError && !Config.PartialUnionTypeResolution: any registered type will get resolved while any unregistered type will return an error.

A union can have several types for a `time.Time` or a `time.Duration`, such as a date and a timestamp. The value then goes
to the type that keeps the most of it, of those that can hold it: a timestamp before a date, a finer unit before a coarser
one, and a timestamp that holds the instant before a local one. To choose the type, name it: `map[string]any{"int.date": t}`.
Decoded into an `any`, all of them are a plain `time.Time` or `time.Duration`, so a date that you encode again can become a
timestamp. Decode the union into a `map[string]any` to keep the name.

#### TextMarshaler and TextUnmarshaler

The interfaces `TextMarshaler` and `TextUnmarshaler` are supported for a `string` schema type. The object will
be tested first for implementation of these interfaces, in the case of a `string` schema, before trying regular
encoding and decoding.

Enums may also implement `TextMarshaler` and `TextUnmarshaler`, and must resolve to valid symbols in the given enum schema.

#### Identical Underlying Types

One type can be [ConvertibleTo](https://go.dev/ref/spec#Conversions) another type if they have identical underlying types.
A non-native type is allowed to be used if it can be convertible to *time.Time*, *big.Rat* or *avro.LogicalDuration* for the particular of *LogicalTypes*.

Ex.: `type Timestamp time.Time`

#### Custom Type Conversion

In case of incompatible types, custom type conversion functions can be registered with the `RegisterTypeConverters` function.
This requires the use of `map[string]any` or `[]any`.
The type conversion for encoding will receive the original value that is to be encoded, and must return a data type that is compatible with the schema, as specified in the table above.
The type conversion for decoding will receive the decoded value with a data type that is compatible with the schema, and its return value will be used as the final decoded value.

#### Untrusted Input

When processing untrusted Avro data, it is important to configure protection against Denial of Service (DoS) attacks. The library provides three configuration options to limit resource allocation:

- `Config.MaxByteSliceSize` - Restricts the maximum size of `bytes` and `string` types (default: `1MiB`)
- `Config.MaxSliceAllocSize` - Limits the maximum size of slice allocations (default: unlimited)
- `Config.MaxMapAllocSize` - Limits the maximum size of map allocations (default: unlimited)

For comprehensive security considerations and configuration requirements, please refer to [SECURITY.md](SECURITY.md).

## Benchmark

Benchmark source code can be found at: [https://github.com/iskorotkov/avro-benchmarks](https://github.com/iskorotkov/avro-benchmarks)

```go
goos: darwin
goarch: arm64
pkg: github.com/iskorotkov/avro-benchmarks
cpu: Apple M4 Pro
BenchmarkGoAvroDecode-12                 1248079               960.1 ns/op           418 B/op         27 allocs/op
BenchmarkGoAvroEncode-12                  941415              1310 ns/op             877 B/op         63 allocs/op
BenchmarkGoGenAvroDecode-12              2594593               466.0 ns/op           320 B/op         11 allocs/op
BenchmarkGoGenAvroEncode-12              5187818               229.2 ns/op           240 B/op          3 allocs/op
BenchmarkHambaDecode-12                  8118740               147.3 ns/op            47 B/op          0 allocs/op
BenchmarkHambaEncode-12                  8540484               139.7 ns/op           112 B/op          1 allocs/op
BenchmarkHeetchDecode-12                   96644             12441 ns/op           37773 B/op        385 allocs/op
BenchmarkHeetchEncode-12                 5392798               221.5 ns/op           384 B/op          5 allocs/op
BenchmarkIskorotkovDecode-12            10105106               118.6 ns/op            47 B/op          0 allocs/op
BenchmarkIskorotkovEncode-12             8573349               139.3 ns/op           112 B/op          1 allocs/op
BenchmarkLinkedinDecode-12               1882018               637.8 ns/op          1688 B/op         35 allocs/op
BenchmarkLinkedinEncode-12               4127374               288.0 ns/op           248 B/op          5 allocs/op
```

Always benchmark with your own workload. The result depends heavily on the data input.

## Go structs generation

Go structs can be generated for you from the schema. The types generated follow the same logic in [types conversions](#types-conversions)
You can use the avrogen command line tool to generate the structs, or use it as a lib in internal commands, it's the `gen` package.

Install the struct generator with:

```shell
go install github.com/iqhive/avro/v2/cmd/avrogen@<version>
```

Example usage assuming there's a valid schema in `in.avsc`:

```shell
avrogen -pkg avro -o bla.go -tags json:snake,yaml:upper-camel in.avsc
```

**Tip:** Omit `-o FILE` to dump the generated Go structs to stdout instead of a file.

Check the options and usage with `-h`:

```shell
avrogen -h
```

### Custom logical type mapping with avrogen

You can register custom logical type mappings to be used during code generation.

The format of a custom logical type mapper is `avroLogicalType,goType[,importPath]`. For example,
to map the logical type `uuid` to the Go type `github.com/google/uuid.UUID`, you would use:

```shell
avrogen -pkg avro -o bla.go -logical-type uuid,uuid.UUID,github.com/google/uuid in.avsc
```

If the type you are mapping to is a built-in Go type (e.g., `string`, `int`, etc.), you can omit the import path element in the mapping definition:

```shell
avrogen -pkg avro -o bla.go -logical-type date,int32 in.avsc
```

If you intend to use multiple custom logical type mappings, you can specify the `-logicaltype` flag multiple times.

### Field type overrides

You can override the generated Go type of a specific field, identified by its record's full name and field
name, without editing the schema. The format is `record.field,goType[,importPath]`, and you can specify
`-fieldtype` multiple times, omitting the import path for built-in Go types:

```shell
avrogen -pkg avro -o bla.go -fieldtype a.b.test.someBytes,json.RawMessage,encoding/json in.avsc
```

A union field receives the override type verbatim, so a nullable field needs an explicit `*` in the Go type
(e.g. `*json.RawMessage`).

## Avro schema validation

### avrosv

A small Avro schema validation command-line utility is also available. This simple tool leverages the
schema parsing functionality of the library, showing validation errors or optionally dumping parsed
schemas to the console. It can be used in CI/CD pipelines to validate schema changes in a repository.

Install the Avro schema validator with:

```shell
go install github.com/iqhive/avro/v2/cmd/avrosv@<version>
```

Example usage assuming there's a valid schema in `in.avsc` (exit status code is `0`):

```shell
avrosv in.avsc
```

An invalid schema will result in a diagnostic output and a non-zero exit status code:

```shell
avrosv bad-default-schema.avsc; echo $?
Error: avro: invalid default for field someString. <nil> not a string
2
```

Schemas referencing other schemas can also be validated by providing all of them (schemas are parsed in order):

```shell
avrosv base-schema.avsc schema-withref.avsc
```

Check the options and usage with `-h`:

```shell
avrosv -h
```

### Name Validation

Avro names are validated according to the
[Avro specification](https://avro.apache.org/docs/1.11.1/specification/#names).

However, the official Java library does not validate said names accordingly, resulting to some files out in the wild
to have invalid names. Thus, this library has a configuration option to allow for these invalid names to be parsed.

```go
avro.SkipNameValidation = true
```

Note that this variable is global, so ideally you'd need to unset it after you're done with the invalid schema.

## Go Version Support

This library supports the last two versions of Go. While the minimum Go version is
not guaranteed to increase along side Go, it may jump from time to time to support
additional features. This will be not be considered a breaking change.

## Who uses this library?

* [Apache Arrow for Go](https://github.com/apache/arrow-go)
* [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go)
* [pulsar-client-go](https://github.com/apache/pulsar-client-go)

Create a GitHub Issue if you use this library and want to be included in this list!
