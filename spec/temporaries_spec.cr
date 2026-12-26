require "./spec_helper"
require "arrow-buffer/arrow/eager_gc"

# A batch that nothing else refers to may be collected while it is written, together with
# its memory. Only optimised builds do so (`crystal spec --release`).

private module Temporary
  # Not inlined, or the caller may still have the address of the result on its stack.
  @[NoInline]
  def self.batch(pool : Arrow::MemoryPool) : Arrow::RecordBatch
    numbers = Arrow::Int64Array.from_nullable(Array(Int64?).new(300) { |i| i % 5 == 0 ? nil : i.to_i64 }, pool: pool)
    floats = Arrow::Float64Array.from_nullable(Array(Float64?).new(300) { |i| i % 7 == 0 ? nil : i / 4 }, pool: pool)
    decimals = Arrow::Decimal128Array.from_nullable(Array(Int128?).new(300) { |i| i % 5 == 0 ? nil : i.to_i128 }, 20, 2, pool: pool)
    flags = Arrow::BooleanArray.from_nullable(Array(Bool?).new(300) { |i| i % 5 == 0 ? nil : i % 3 == 0 }, pool: pool)
    texts = Arrow::Utf8ViewArray.from_nullable(Array(String?).new(300) { |i| i % 7 == 0 ? nil : "a value of some length #{i % 90}" }, pool: pool)
    columns = [numbers, floats, decimals, flags, texts] of Arrow::ColumnArray
    Arrow::RecordBatch.new(Arrow::Schema.new(columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) }), columns)
  end

  @[NoInline]
  def self.write(format : Arrow::Parquet::Format, pool : Arrow::MemoryPool) : Bytes
    io = IO::Memory.new
    format.write_batches(io, batch(pool).schema, [batch(pool), batch(pool)])
    io.to_slice
  end
end

describe "Arrow::Parquet with temporary batches" do
  {Arrow::Parquet::Compression::Uncompressed, Arrow::Parquet::Compression::Snappy, Arrow::Parquet::Compression::Zstd}.each do |option|
    it "writes and reads files (#{option})" do
      pool = Arrow::MemoryPool.new
      format = Arrow::Parquet::Format.new(writer_options: Arrow::Parquet::WriterOptions.new(compression: option, page_rows: 100, bloom_filter_columns: ["c0", "c4"]))
      batch = Temporary.batch(pool)
      Arrow::EagerGC.run do
        read = format.read_all(IO::Memory.new(Temporary.write(format, pool), writable: false), Arrow::File::ReadOptions.new(pool: pool))
        read.sum(&.row_count).should eq(600)
        row = 0
        read.each do |part|
          while part.row_count > 0
            count = Math.min(300 - row % 300, part.row_count)
            part.slice(0, count).value_equal?(batch.slice(row % 300, count), ignore_labels: true).should be_true
            row += count
            part = part.slice(count, part.row_count - count)
          end
        end
      end
      Arrow.keep_alive(batch)
    end
  end
end
