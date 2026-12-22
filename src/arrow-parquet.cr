require "arrow-array"
require "arrow-select"
require "object-store"

require "./arrow/parquet/sbbf"
require "./arrow/parquet/thrift"
require "./arrow/parquet/metadata"
require "./arrow/parquet/codecs"
require "./arrow/parquet/parquet"

module Arrow
  module Parquet
    VERSION = "0.1.0"
  end
end
