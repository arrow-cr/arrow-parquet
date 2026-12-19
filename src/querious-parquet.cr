require "querious-engine"
require "querious-bloom"
require "./querious/io/parquet/thrift"
require "./querious/io/parquet/metadata"
require "./querious/io/parquet/parquet"

module Querious
  class Session
    def register_parquet(name : String, uri : String) : IOFormat::Parquet::ParquetTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::Parquet::ParquetTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

    def write_parquet(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : IOFormat::Parquet::WriterOptions = IOFormat::Parquet::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = IOFormat::Parquet::Writer.write_stream(execute_stream(plan), io, memory_pool, options)
      end
      rows
    end
  end
end
