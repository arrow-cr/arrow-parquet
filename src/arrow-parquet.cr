require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-file"
require "object-store"
require "snappy"
require "zstd"

# Apache Arrow for Crystal namespace.
module Arrow
  # Apache Parquet 1.0/2.0 columnar file reader, writer, metadata codec, and
  # `Arrow::File::Format` implementation for Crystal Arrow.
  #
  # ```
  # require "arrow-parquet"
  #
  # pool = Arrow::MemoryPool.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
  # ])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Utf8ViewArray.from_nullable(["alpha", nil], pool: pool),
  # ] of Arrow::ColumnArray)
  #
  # io = IO::Memory.new
  # begin
  #   Arrow::Parquet::Writer.write_batches([batch], schema, io, pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # batches = Arrow::Parquet::Reader.read_all(io, pool: pool)
  # begin
  #   batches.sum(&.row_count) # => 2
  # ensure
  #   batches.each(&.release)
  # end
  # ```
  module Parquet
    # Semantic version of the `arrow-parquet` shard.
    VERSION = "1.0.2"

    # Alias for `Arrow::Stats::Hasher` (XXH64 with seed 0 per Parquet SBBF spec).
    alias Hasher = Arrow::Stats::Hasher
    # Alias for `Arrow::Stats::SplitBlockBloomFilter` (256-bit Parquet SBBF).
    alias SplitBlockBloomFilter = Arrow::Stats::SplitBlockBloomFilter
    # Alias for `Arrow::Stats::BloomFilterCache` (LRU cache for decoded SBBFs).
    alias BloomFilterCache = Arrow::Stats::BloomFilterCache
  end
end

require "./arrow/parquet/thrift"
require "./arrow/parquet/crypto"
require "./arrow/parquet/metadata"
require "./arrow/parquet/arrow_schema"
require "./arrow/parquet/schema_tree"
require "./arrow/parquet/decimal"
require "./arrow/parquet/lz4"
require "./arrow/parquet/brotli"
require "./arrow/parquet/codecs"
require "./arrow/parquet/encodings"
require "./arrow/parquet/parquet"
require "./arrow/parquet/page_reader"
require "./arrow/parquet/sinks"
require "./arrow/parquet/selective_decoder"
require "./arrow/parquet/page_index"
require "./arrow/parquet/column_reader"
require "./arrow/parquet/nested_reader"
require "./arrow/parquet/writer"
require "./arrow/parquet/format"
