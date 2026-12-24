# arrow-parquet

Apache Parquet 1.0/2.0 columnar file reader and writer for Crystal Arrow (`Arrow::Parquet`), implementing the uniform `Arrow::File::Format` interface with Thrift Compact Protocol metadata, DataPage V1/V2, dictionary encoding, Split-Block Bloom Filters, and `ObjectStore` range reads.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::Parquet::Format` registers with `Arrow::File::Registry` (`.parquet`) and streams row groups lazily via `Arrow::Parquet::RowGroupBatchStream` with projection pushdown, predicate pruning, row limits, cooperative cancellation, and `Arrow::Stats::ReadMetrics`.
- **Thrift Compact Protocol (`TCompactProtocol`):** Pure-Crystal `Arrow::Parquet::Thrift::Writer` and `Thrift::Reader` for `FileMetaData`, `RowGroupMeta`, `ColumnChunkMeta`, `SchemaElement`, `PageHeader`, `ColumnStatistics`, and `BloomFilterHeader` (with `column_orders` emission and unknown-field skipping for cross-engine compatibility).
- **Encodings & DataPages:** `PLAIN`, `RLE_DICTIONARY` / `PLAIN_DICTIONARY` (with automatic high-cardinality fallback via `Arrow::DictionaryEncoder`), RLE/Bit-Packed definition levels, and both `DataPage` (V1) and `DataPageV2`.
- **Compression codecs:** `Uncompressed`, `Snappy` (`Arrow::Parquet::SnappyCodec`, aliasing `::Snappy` from `compress-cr/snappy`), `Gzip` (Crystal stdlib `Compress::Gzip`), and `Zstd` (`Arrow::Parquet::ZstdCodec`, wrapping pooled `libzstd` contexts from `compress-cr/zstd`).
- **Two-stage row-group pruning & Bloom filters:** `Arrow::Parquet::RowGroupPruner` evaluates `Arrow::Predicate` (`RowGroupPredicate`) expressions against min/max and null-count statistics via `Arrow::Stats::Pruner`, then lazily checks Apache Parquet Split-Block Bloom Filters (`SplitBlockBloomFilter`, `Hasher`, and `BloomFilterCache` alias `Arrow::Stats::*`).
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

## Testing

```bash
crystal spec
```

## License

MIT
