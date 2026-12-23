require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-file"
require "object-store"
require "snappy"
require "zstd"

module Arrow
  module Parquet
    VERSION = "0.1.0"

    alias Hasher = Arrow::Stats::Hasher
    alias SplitBlockBloomFilter = Arrow::Stats::SplitBlockBloomFilter
    alias BloomFilterCache = Arrow::Stats::BloomFilterCache
  end
end

require "./arrow/parquet/thrift"
require "./arrow/parquet/metadata"
require "./arrow/parquet/codecs"
require "./arrow/parquet/parquet"
require "./arrow/parquet/format"
