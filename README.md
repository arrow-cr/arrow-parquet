# querious-parquet

Pure-Crystal Apache Parquet (`PAR1`) columnar file format reader and writer for Querious—the Crystal equivalent of Rust's `parquet` crate in the Apache Arrow / DataFusion ecosystem.

## Features

- **Native Parquet container & Thrift codec:** Implements `PAR1` framing, Thrift Compact Protocol metadata parsing/serialization, and `FileMetaData` / `RowGroup` / `ColumnChunk` inspection without C++ Arrow dependencies.
- **Encodings & compression codecs:** Supports `PLAIN`, RLE/Bit-Packed definition & repetition levels, dictionary encoding, plus `UNCOMPRESSED`, `GZIP`, `SNAPPY`, and `ZSTD` (`libzstd`) page compression.
- **Query pushdown optimizations:** Row-group min/max statistics pruning, bloom/page-index skipping, projection pushdown (reading only required column byte ranges via `ObjectStore#get_range`), and limit pushdown.
- **Streaming `Session` integration:** Registers `Session#register_parquet` (`IOFormat::Parquet::ParquetTable`) and `Session#write_parquet` (`IOFormat::Parquet::Writer`) directly on `Querious::Session`.
- **Zero-leak off-GC memory:** Decodes column pages directly into `Querious::Columnar::MemoryPool`-tracked `RecordBatch`es.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-parquet:
    github: querious-cr/parquet
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (for Zstd page compression/decompression).

## Quick Example

```crystal
require "querious-parquet"

session = Querious::Session.new
session.register_parquet("events", "file:///data/events.parquet")

plan = session.sql("SELECT event_type, COUNT(*) AS cnt FROM events GROUP BY event_type")
rows = session.write_parquet(plan, "file:///tmp/summary.parquet")
puts "Wrote #{rows} summary rows"
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
