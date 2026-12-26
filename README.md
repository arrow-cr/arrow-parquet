# arrow-parquet

Apache Parquet 1.0/2.0 columnar file reader and writer for Crystal Arrow (`Arrow::Parquet`), implementing the uniform `Arrow::File::Format` interface with Thrift Compact Protocol metadata, DataPage V1/V2, dictionary encoding, Split-Block Bloom Filters, and `ObjectStore` range reads.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::Parquet::Format` registers with `Arrow::File::Registry` (`.parquet`) and streams row groups lazily via `Arrow::Parquet::RowGroupBatchStream` with projection pushdown, predicate pruning, row limits, cooperative cancellation, and `Arrow::Stats::ReadMetrics`.
- **Thrift Compact Protocol (`TCompactProtocol`):** Pure-Crystal `Arrow::Parquet::Thrift::Writer` and `Thrift::Reader` for `FileMetaData`, `RowGroupMeta`, `ColumnChunkMeta`, `SchemaElement`, `PageHeader`, `ColumnStatistics`, and `BloomFilterHeader` (with `column_orders` emission and unknown-field skipping for cross-engine compatibility).
- **Nested columns:** Lists, structs and maps in any nesting, with nulls at every level, are read and written as standard Parquet groups. Lists of older writers (two levels, or a repeated column without annotation) are understood too. Single parts can be projected by path (`address.city`, `points.element.x`), and columns that are not read never get in the way, whatever their type.
- **Encodings:** `PLAIN`, `RLE_DICTIONARY` / `PLAIN_DICTIONARY` (with fallback for high cardinality), `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT` and `RLE` booleans are read and written; `ALP` and the deprecated `BIT_PACKED` levels are read.
- **Pages:** `DataPage` (V1) and `DataPageV2`, split by size and row count, with checksums that are written and verified. A page index (column and offset index) is written, and lets readers skip pages that cannot match a predicate. Wanted pages that lie close together are fetched with one read. Checksums use the CRC and carry-less multiplication instructions of the CPU where there are any.
- **Metadata:** Field IDs, key-value metadata, sort order, and the `ARROW:schema` entry, which restores time zone names and other Arrow types in both directions with pyarrow.
- **Encryption:** Parquet modular encryption with `AES_GCM_V1` and `AES_GCM_CTR_V1`, encrypted or signed footers, and keys per column, after an additional `require`. See [Encryption](#encryption).
- **Not supported (raises `Arrow::UnsupportedError`):** the `LZO` codec, and columns stored in other files. Such a column does not keep others from being read. See [Types](#types) for how other types are mapped.
- **Decimals:** `DECIMAL` columns of up to 38 digits read as `Arrow::Decimal128Array` from any physical type (`INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY`, `BYTE_ARRAY`), and of up to 76 digits as `Arrow::Decimal256Array`, with min/max pruning. Decimals of every Arrow width are written as `INT32` up to 9 digits, `INT64` up to 18, and the shortest `FIXED_LEN_BYTE_ARRAY` beyond that. Parquet has no decimals with a negative scale, or one above the precision, so writing those raises `Arrow::UnsupportedError`.
- **Variant, geometry and other extension types:** `VARIANT` columns, shredded or not, and `GEOMETRY`, `GEOGRAPHY`, `UUID`, `JSON`, `BSON` and `ENUM` annotations are kept in the field metadata and written back. See [Extension types](#extension-types).
- **Selective decoding:** `Reader.read_column_chunk(..., selection: rows)` and `Reader.read_row_group(..., selection: rows)` return only the rows at the given positions, skipping pages without any of them and not materializing the other values. With a page index, this includes each leaf of nested columns.
- **Compression codecs:** `Uncompressed`, `Snappy` (`Arrow::Parquet::SnappyCodec`, aliasing `::Snappy` from `compress-cr/snappy`), `Gzip` (Crystal stdlib `Compress::Gzip`), `Zstd` (`Arrow::Parquet::ZstdCodec`, wrapping pooled `libzstd` contexts from `compress-cr/zstd`), and pure-Crystal `Brotli`, `Lz4Raw` and the older `Lz4` with Hadoop frames.
- **Row-group and page pruning & Bloom filters:** `Arrow::Parquet::RowGroupPruner` evaluates `Arrow::Predicate` (`RowGroupPredicate`) expressions against min/max and null-count statistics via `Arrow::Stats::Pruner`, then lazily checks Apache Parquet Split-Block Bloom Filters (`SplitBlockBloomFilter`, `Hasher`, and `BloomFilterCache` alias `Arrow::Stats::*`). `RowGroupPruner.row_ranges` narrows what is left down to pages. Fields of structs work too, as `"address.city"`, with `prune_leaves` for the Bloom filters of such columns. Predicates only ever leave out rows that cannot match, so the rows that are returned still have to be filtered.
- **Cloud-friendly I/O & off-GC Arrow batches:** Tail-range footer reads (`Reader.read_metadata`), single-range Bloom filter fetches, column projection pushdown, and deterministic `Arrow::MemoryPool` decoding.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-parquet:
    github: arrow-cr/arrow-parquet
    version: ~> 1.0.0
```

**Native prerequisites:**
- `libzstd-dev` and `pkg-config` (required by `compress-cr/zstd` for Zstd page compression and decompression).

## Quick Example

```crystal
require "arrow-parquet"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
  Arrow::Field.new("latency_ms", Arrow::DataType.float64, nullable: true),
])

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
  Arrow::Utf8ViewArray.from_nullable(["api", "billing", nil], pool: pool),
  Arrow::Float64Array.from_nullable([12.5, 48.0, 9.2], pool: pool),
] of Arrow::ColumnArray)

opts = Arrow::Parquet::WriterOptions.new(
  compression: Arrow::Parquet::Compression::Zstd,
  row_group_size: 1024,
  use_dictionary: true,
  data_page_version: 2,
  bloom_filter_columns: ["service"],
)

io = IO::Memory.new
begin
  Arrow::Parquet::Writer.write_batches([batch], schema, io, pool: pool, options: opts)
ensure
  batch.release
end

# Read with projection pushdown and predicate pruning
predicates = [Arrow::Predicate.eq("service", "billing")]
batches = Arrow::Parquet::Reader.read_all(
  io,
  pool: pool,
  projection: [0, 1],
  predicates: predicates,
)
begin
  batches.each do |rb|
    puts "Read #{rb.row_count} rows, columns: #{rb.schema.column_names}"
  end
ensure
  batches.each(&.release)
end

# Or use the uniform Arrow::File::Format interface
format = Arrow::Parquet::Format.new(writer_options: opts, pool: pool)
meta = format.read_metadata(io)
puts "Total rows: #{meta.row_count}, row groups: #{meta.row_group_count}"
```

## Nested columns

```crystal
meta = Arrow::Parquet::Reader.read_metadata(io)
meta.tree.leaves.map(&.dotted_path)              # => ["id", "address.city", "address.zip", "tags.element"]
meta.tree.find("address.city").try(&.data_type)  # => Utf8View

# Read some parts of them only.
batches = Arrow::Parquet::Reader.read_all(io, pool: pool, paths: ["id", "address.city"])

# The same for a single row group, or for some of its rows.
tree = meta.tree.project(["address.city"])
Arrow::Parquet::Reader.read_row_group(io, meta, 0, tree: tree, pool: pool, selection: Slice[0_u32, 5_u32])
```

Every leaf column has its own statistics, in `meta.row_groups[i].columns[leaf.leaf_index]`. `RowGroupMeta#column?(i)` returns the column chunk of the top level column `i`, or `nil` if that is nested.

Earlier versions of this shard wrote lists as JSON strings. Such columns are still read as strings, or as lists by passing a field of a list type to `Reader.read_column_chunk`.

## Writing

```crystal
options = Arrow::Parquet::WriterOptions.new(
  column_encodings: {"at" => Arrow::Parquet::Encoding::DeltaBinaryPacked, "points.element.x" => Arrow::Parquet::Encoding::ByteStreamSplit},
  key_value_metadata: {"source" => "sensors"},
  field_ids: {"at" => 1, "points" => 2, "points.element" => 3},
  sorting_columns: [Arrow::Parquet::WriterOptions::SortColumn.new("at")],
  page_rows: 10_000,
)

meta = Arrow::Parquet::Writer.open(io, schema, pool, options) do |writer|
  while batch = next_batch
    writer.write(batch)
    batch.release
  end
end
```

`write_page_index`, `write_page_checksums` and `store_arrow_schema` are on by default. Bounds are left out of the statistics of `Float` columns with NaN, as other readers would skip rows because of them; `ColumnStatistics#nan_count` tells how many there are.

## Encryption

```crystal
require "arrow-parquet/encryption"

encryption = Arrow::Parquet::FileEncryption.new(
  footer_key: Arrow::Parquet::EncryptionKey.new(footer_key, "footer"), # 16, 24 or 32 bytes, and how readers find them
  column_keys: {"salary" => Arrow::Parquet::EncryptionKey.new(salary_key, "hr")},
)
options = Arrow::Parquet::WriterOptions.new(encryption: encryption)
Arrow::Parquet::Writer.write_batches([batch], schema, io, pool, options)

# With the keys, or a block that finds them by what the writer stored about them.
decryption = Arrow::Parquet::FileDecryption.new { |name| keys[String.new(name)]? }
meta = Arrow::Parquet::Reader.read_metadata(io, decryption)
batches = Arrow::Parquet::Reader.read_all(io, metadata: meta, pool: pool)
```

- Columns without a key of their own are encrypted with that of the footer, or not at all with `encrypt_other_columns: false`. Reading a column takes its key; the others can be read without it.
- `plaintext_footer: true` leaves the schema readable for programs that know nothing about encryption. The footer is signed then, and the signature is checked by those with the key.
- `cipher: Arrow::Parquet::EncryptionCipher::AesGcmCtrV1` is faster, but does not notice changes to pages.
- Data pages of version 2, which are not the default, are written the way PyArrow and Arrow C++ expect. parquet-java and Spark cannot read those: for them, pass `encrypt_levels: false`, which leaves unprotected where nulls are and where lists end, or keep version 1, which everybody reads. This shard reads both kinds.
- One `FileEncryption` or `KeyRing` refuses to use a key more than 2^32 times, because AES-GCM is not safe beyond that. This does not count what others encrypt with the same key.
- An `aad_prefix` ties a file to its name or place, so that it cannot be passed off as another one.
- `FileDecryption` refuses files that are not encrypted, unless `allow_plaintext_files: true`.
- `KeyRing` stores random keys for each file in the file itself, encrypted by a `KeyService` that you write for your key management. PyArrow (`CryptoFactory`), parquet-java and Spark do the same, and either side finds the keys of the other. A ring remembers unwrapped keys for `cache_lifetime`, 10 minutes by default, so that keys that were revoked do not work for longer than that.

This uses the OpenSSL library that `object-store` already needs. Files were exchanged with PyArrow in both directions, with every combination of these options (except that it cannot read `encrypt_levels: false`), and with parquet-java 1.17 and Spark 4.1. Files of DuckDB are read too, although they leave out parts of the specification, which is why PyArrow cannot read them. `encryption: Arrow::Parquet::FileEncryption.duckdb(key)` writes files of that form. DuckDB 2.0 reads all of these, while it fails on files of the standard form with columns that are nested or have several pages, also on those of PyArrow. Nothing in such files protects against swapping parts that are encrypted with the same key.

## Types

| Parquet | Arrow |
| --- | --- |
| `BOOLEAN`, integers of all widths, `FLOAT`, `DOUBLE` | the same |
| `FLOAT16` | `Float16` |
| `STRING`, `ENUM`, `JSON` | `Utf8View` |
| `BYTE_ARRAY`, `BSON`, `GEOMETRY`, `GEOGRAPHY` | `BinaryView` |
| `FIXED_LEN_BYTE_ARRAY`, `UUID` | `FixedSizeBinary` |
| `DECIMAL` | `Decimal128`, or `Decimal256` above 38 digits |
| `DATE` | `Date32` |
| `TIME` | `Time32` for milliseconds, `Time64` for microseconds and nanoseconds |
| `TIMESTAMP` | `Timestamp`, with the time zone if one was stored. Seconds are written as milliseconds |
| `INT96` | `Timestamp`, in nanoseconds unless `FileMetaData#int96_unit` is changed (read only) |
| `INTERVAL` | `Interval(MonthDayNano)` |
| `LIST`, `MAP`, groups, `VARIANT` | `List`, `Map`, `Struct` |

These Arrow types have no Parquet type of their own. Files written by this shard or by pyarrow say in their `ARROW:schema` entry what they were, and most are restored from that:

| Arrow | Written as | Read back as |
| --- | --- | --- |
| `Date64` | `DATE` | `Date64` |
| `Decimal32`, `Decimal64` | `DECIMAL` | the same |
| `Time32` in seconds | `TIME(MILLIS)` | `Time32` in milliseconds |
| `FixedSizeList`, `ListView` | `LIST` | the same |
| `Dictionary` | its values | its values, or a `Dictionary` with `FileMetaData#keep_dictionaries = true` |
| `RunEndEncoded` | its values | its values |
| `Union` | not at all: raises `Arrow::UnsupportedError`, as in pyarrow | |

Whether fields may be null, and their metadata, are kept at every level of nesting. To read a column as another type that has the same representation, such as `Int64` for `TIME(MICROS)` or `BinaryView` for `UUID`, pass a field of that type to `Reader.read_column_chunk`.

> **Changed:** earlier versions read `TIME` as `Int32` or `Int64`, `FLOAT16` as `Float32`, and `FIXED_LEN_BYTE_ARRAY` and `UUID` as `BinaryView`.

### Extension types

`UUID`, `JSON` and `VARIANT` columns have the canonical Arrow extension name in their field metadata (`arrow.uuid`, `arrow.json`, `arrow.parquet.variant`). An annotation that the Arrow type does not express is also in the metadata, under `SchemaElement::LOGICAL_TYPE_KEY`, with the reference system of geometry under `CRS_KEY` and the edges of geography under `EDGES_KEY`. The writer turns either back into the annotation:

```crystal
shape = Arrow::Field.new("shape", Arrow::DataType.binary_view, metadata: {
  Arrow::Parquet::SchemaElement::LOGICAL_TYPE_KEY => "GEOMETRY",
  Arrow::Parquet::SchemaElement::CRS_KEY          => "EPSG:5070",
})
```

A `VARIANT` column is a struct of `metadata`, `value` and, if shredded, `typed_value`. [`arrow-variant`](https://github.com/arrow-cr/arrow-variant) creates and reads such structs:

```crystal
column = Arrow::Variant::VariantColumn.from_json([%({"id": 1}), nil], pool: pool)
schema = Arrow::Schema.new([column.field("event")]) # tagged as arrow.parquet.variant
```

Spark 4.0 cannot open files that have the `VARIANT` annotation, not even those of other writers. For it, leave the extension name out of the field metadata; Spark 4.1 and later and DuckDB read both.

### Reading by Spark

parquet-mr reads everything that this shard writes, but Spark SQL does not know `TIME` in milliseconds or nanoseconds, `FLOAT16`, `UUID` and decimals above 38 digits, and its vectorized reader does not know `BYTE_STREAM_SPLIT`. Bloom filters are not written for `BOOLEAN` columns, as parquet-mr fails on them.

## Testing

```bash
crystal spec
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
