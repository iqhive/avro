# Memory Allocation Controls

## Summary

This library includes configuration options to prevent denial-of-service attacks through excessive memory allocation when processing untrusted Avro data. Users should configure appropriate limits based on their use case.

## Required Configuration

Users processing untrusted Avro data **must** configure appropriate size limits using the `Config` struct. Adjust these values based on your legitimate data requirements. Lower values provide better protection but may reject valid large datasets.

```go
cfg := avro.Config{
    MaxByteSliceSize:  102_400, // 100 kiB - limit for bytes/string types
    MaxSliceAllocSize: 10_000,  // 10k - limit for array lengths
    MaxMapAllocSize:   10_000,  // 10k - limit for map sizes
}
api := cfg.Freeze()

// Now use the frozen API for untrusted data, e.g.:
err := api.Unmarshal(schema, untrustedData, &result)
```

Alternatively update the defaults globally:

```go
avro.DefaultConfig = avro.Config{
    MaxByteSliceSize:  102_400, // 100 kiB - limit for bytes/string types
    MaxSliceAllocSize: 10_000,  // 10k - limit for array lengths
    MaxMapAllocSize:   10_000,  // 10k - limit for map sizes
}.Freeze()

// Now use the Avro functionality for untrusted data, e.g.:
decoder, err := avro.NewDecoder(schema, untrustedReader)
```

That suits untrusted data that you read with a schema of your own. When the schema is untrusted too, as in a container file or a message whose schema comes from a registry, use a config that nothing else uses, for the reason given [below](#the-schema-in-the-header).

## Configuration Guidelines

1. **MaxByteSliceSize**: Controls the maximum size of individual `bytes` or `string` values. Default: 1 MiB. Set to -1 to disable (not recommended for untrusted input).

2. **MaxSliceAllocSize**: Controls the maximum length of an individual array. Default: unlimited. Set this to a reasonable value based on your expected data size.

3. **MaxMapAllocSize**: Controls the maximum capacity of an individual map. Default: unlimited. Set this to a reasonable value based on your expected data size.

## Decoding untrusted OCF (Object Container Files)

OCF files contain a sequence of *blocks*. Each block declares its compressed size in a header, then carries a compressed payload (deflate, snappy, or zstandard) followed by a 16-byte sync marker. Two separate caps protect the decoder against hostile or corrupt input:

```go
dec, err := ocf.NewDecoder(
    untrustedReader,
    ocf.WithMaxBlockBytes(16 << 20),             // compressed cap, 16 MiB
    ocf.WithMaxDecompressedBlockBytes(64 << 20), // decompressed cap, 64 MiB
)
```

| Option | What it bounds | Defends against |
| --- | --- | --- |
| `WithMaxBlockBytes(n)` | the **compressed** block size declared in the block header, checked before any allocation | a header that claims a huge block (forced pre-allocation OOM) |
| `WithMaxDecompressedBlockBytes(n)` | the **decompressed** output produced by the codec | zip-bomb-style amplification (small block expands to gigabytes) |

Both caps default to unlimited for backward compatibility. **For untrusted input, both must be set.** A compressed cap alone is not sufficient: deflate, snappy, and zstandard all support amplification ratios well past 1000:1.

### Codec coverage

- **`null`** — no compression, no amplification. The decompressed cap is implicitly enforced by the compressed cap.
- **`deflate`** — the cap is enforced by a `LimitReader` wrapping `io.ReadAll`. Streams that would expand past the cap error out without growing the buffer further.
- **`snappy`** — the cap is checked against the varint length header *before* `snappy.Decode` allocates the destination buffer. A header claiming N bytes of decoded data is rejected when N exceeds the cap.
- **`zstandard`** — for a decoder the library constructs itself, the cap is installed as `zstd.WithDecoderMaxMemory` at construction time, so an oversized frame is rejected *during* decoding before it is fully materialized. **A shared decoder supplied via `WithZStandardDecoder` does not get this protection:** the library cannot install `WithDecoderMaxMemory` on a decoder it does not own, so `DecodeAll` materializes the *entire* decompressed frame in memory and the OCF-level cap only rejects it afterwards. That post-decode check stops the oversized data from being *used*, but it does **not** prevent the allocation — a small block can still OOM the process. If you process untrusted input with a shared decoder, you **must** construct that decoder yourself with `zstd.WithDecoderMaxMemory` set, or simply not share a decoder.

### Reading OCF metadata (header)

The OCF header itself contains a `map<string, bytes>` of arbitrary metadata, parsed *before* any data block — and therefore before any of the block-level caps above can apply. It is bounded only by `MaxByteSliceSize` and `MaxMapAllocSize` from the value-decoder config. `MaxMapAllocSize` defaults to effectively unbounded (`1<<48` on 64-bit platforms), so a hostile header declaring a huge entry count can OOM the decoder before a single block is read. **For untrusted input you must** pass `WithDecoderConfig` a frozen `avro.Config` that sets `MaxMapAllocSize` (and `MaxByteSliceSize`) to sane values, in addition to the OCF-specific caps above.

### The schema in the header

The header also holds the schema that the file was written with. `ocf.NewDecoder` parses it in a schema cache of its own, and so does an encoder that appends to an existing file, so a file can neither replace the types that your application has parsed nor use them. **For untrusted input, do not** pass `WithDecoderSchemaCache` or `WithEncoderSchemaCache` a cache that other schemas are parsed in, such as `avro.DefaultSchemaCache`. The file's definition of `com.example.Order` would replace yours there, and every schema parsed later that names `com.example.Order` would use it, with no error.

Up to v2.37.2 the default was `avro.DefaultSchemaCache`, and even a file that `NewDecoder` refused left its types there. In those versions, pass `ocf.WithDecoderSchemaCache(&avro.SchemaCache{})`, and `ocf.WithEncoderSchemaCache(&avro.SchemaCache{})` to append to a file.

**If your program reads many files from strangers, freeze a new config for each file.** A frozen `avro.Config`, such as `avro.DefaultConfig`, never lets go of the codecs that it has built, so it grows with every new schema.

The size of a `fixed` costs memory for good, whatever the config. Read into an `any` or a `map[string]any`, such a value becomes a Go array, and Go never frees the type of an array. Each size that is new to your program takes about 1 KB for as long as the program runs, so a schema of 340 KB can take 6 MB for good. A struct with a field such as `[16]byte` for the value, or with none, takes nothing.

Up to v2.37.2 there is another reason for a config that nothing else uses. A config found its codecs by a fingerprint that leaves out docs and custom properties. If your application uses the same config, a `TypeConverter` that reads those could be given the file's schema in place of yours, where the two differ only in them.

## Schemas from a registry

`registry.NewClient` gives each client a schema cache of its own, for the same reason. `registry.WithSchemaCache` makes it use another. Let it share a cache that holds your application's types only if you trust the registry to define them. Up to v2.37.2 every client used `avro.DefaultSchemaCache`, and no option changed that. A client keeps every schema that it has fetched, and a config every codec that it has built. If you do not trust the registry, give the decoder a config that nothing else uses, with `registry.WithAPI`, so that you can replace the client and the config when they have grown.

A schema can reference others, which the client then fetches: at most 1000 for one schema, and past that it returns an error. The context that you pass to the client bounds how long this takes. [What a schema can cost](#what-a-schema-can-cost) holds for each of them, and not for all of them together.

## Parsing schemas you do not trust

`avro.Parse`, `avro.MustParse`, `avro.ParseBytes`, `avro.ParseFiles`, `avro.NewEncoder`, `avro.NewDecoder` and `gen.Struct` add the types of the schema they parse to `avro.DefaultSchemaCache`, in place of any that have the same names. So does `ocf.NewEncoder` with the schema text that it is given, unless `ocf.WithEncoderSchemaCache` names another cache. Parse a schema that you do not trust in a cache of its own:

```go
schema, err := avro.ParseWithCache(untrustedSchema, "", &avro.SchemaCache{})
```

### What a schema can cost

To parse a schema, to build its codecs, and to skip the data that your Go type has no field for, takes time and memory in step with the size of the schema and of the data. To resolve a writer's schema against yours can take the two sizes multiplied. If many of your types share one name in several namespaces and hold each other, a writer's schema of 1 MB can take a few seconds. The parser refuses a schema that stands for much more than its text, such as one whose defaults hold each other many times over: with every name and default written in full, it may take 16 MiB, and 8 bytes more for each byte of its text. Each value in a default counts 64 bytes more. Records that take no bytes in the data count as [array elements that take none](https://pkg.go.dev/github.com/iqhive/avro/v2#Config) do: a value may hold 8 for each of its bytes, plus 1024, or plus `MaxSliceAllocSize` if that is less.

Two things are still yours to bound:

- **The schema's own size.** `MaxByteSliceSize` bounds the schema in a container file. The registry client reads answers of any size. If you do not trust the registry, give the client an `http.Client` that limits them, with `registry.WithHTTPClient`.
- **The size of a whole value.** The limits above each bound one string, one array or one map, and a value can hold many. Read into an `any`, a record becomes a map with an entry for each of its fields, also for those that take no bytes in the data. A record of one byte can then need as much memory as the schema is long, and an array can hold thousands of them. Decode such data into a struct that has only the fields you need: the decoder skips the others.

Up to v2.37.2 the limits do not bound what a schema costs. A schema of 100 KB, from a container file or from a registry, could take a minute or gigabytes of memory to read its first value, and one of 4 KB could keep the parser busy for good.
