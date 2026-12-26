require "./spec_helper"

private def decimal_batch(columns : Hash(String, {Array(Int128?), Int32, Int32}), pool : Arrow::MemoryPool, nullable = true) : Arrow::RecordBatch
  fields = columns.map { |name, (_, p, s)| Arrow::Field.new(name, Arrow::DataType.decimal128(p, s), nullable: nullable) }
  arrays = columns.values.map do |(values, p, s)|
    Arrow::Decimal128Array.from_nullable(values, pool: pool, data_type: Arrow::DataType.decimal128(p, s)).as(Arrow::ColumnArray)
  end
  Arrow::RecordBatch.new(Arrow::Schema.new(fields), arrays)
end

private def strings(col : Arrow::ColumnArray) : Array(String?)
  dec = col.as(Arrow::Decimal128Array)
  Array.new(dec.length) { |i| dec.format_value?(i) }
end

private def decode(data : Bytes, dt : Arrow::DataType, count : Int32, physical : Arrow::Parquet::PhysicalType, width : Int32? = nil) : Array(Int128?)
  pool = Arrow::MemoryPool.new
  col, consumed = Arrow::Parquet::PlainCodec.decode_column_bytes(data, dt, count, nil, pool, physical, width)
  consumed.should eq(data.size)
  col.as(Arrow::Decimal128Array).to_a
ensure
  col.try(&.release)
end

describe "Parquet DECIMAL" do
  {"dict" => 10, "plain" => 1000}.each do |kind, modulus|
    it "reads INT32, INT64, and fixed-length decimals from a #{kind}-encoded DuckDB file" do
      with_checked_pool do |pool|
        io = IO::Memory.new(File.open("#{__DIR__}/fixtures/duckdb_decimal_#{kind}.parquet", &.getb_to_end))
        meta = Arrow::Parquet::Reader.read_metadata(io)
        meta.row_groups[0].columns[1..].map(&.physical_type.to_s).should eq(%w(Int32 Int64 FixedLenByteArray))
        # DuckDB never dictionary-encodes 128-bit values.
        meta.row_groups[0].columns[1..2].all?(&.dictionary_page_offset).should eq(kind == "dict")
        meta.to_arrow_schema.fields[1..].map(&.data_type).should eq([
          Arrow::DataType.decimal128(9, 2), Arrow::DataType.decimal128(18, 3), Arrow::DataType.decimal128(38, 4),
        ])

        batches = Arrow::Parquet::Reader.read_all(io, pool: pool)
        batches.size.should eq(1)
        steps = [125_i128, 123456789125_i128, 100000000000000000000_i128 * 10_000]
        steps.each_with_index do |step, c|
          expected = Array.new(300) { |i| i % 7 == 3 ? nil : step * (i % modulus - 50) }
          batches[0][c + 1].as(Arrow::Decimal128Array).to_a.should eq(expected)
        end
        batches.each(&.release)
      end
    end
  end

  it "round-trips every precision at its extremes with the narrowest storage" do
    with_checked_pool do |pool|
      columns = {} of String => {Array(Int128?), Int32, Int32}
      (1..38).each do |p|
        max = (Arrow::Decimal128Array::POW10_U128[p] - 1).to_i128
        columns["d#{p}"] = {[max, -max, nil, 0_i128, 1_i128, -1_i128] of Int128?, p, p // 2}
      end
      batch = decimal_batch(columns, pool)

      [1, 2].each do |page_version|
        io = IO::Memory.new
        options = Arrow::Parquet::WriterOptions.new(data_page_version: page_version)
        Arrow::Parquet::Writer.write_batches([batch], batch.schema, io, pool: pool, options: options)

        meta = Arrow::Parquet::Reader.read_metadata(io)
        meta.to_arrow_schema.should eq(batch.schema)
        types = meta.row_groups[0].columns.map(&.physical_type.to_s)
        types.should eq(["Int32"] * 9 + ["Int64"] * 9 + ["FixedLenByteArray"] * 20)
        meta.schema_elements.last.type_length.should eq(16)
        meta.schema_elements[19].type_length.should eq(9)

        read = Arrow::Parquet::Reader.read_all(io, pool: pool)
        38.times { |c| strings(read[0][c]).should eq(strings(batch[c])) }
        read.each(&.release)
      end
      batch.release
    end
  end

  it "decodes big-endian byte arrays of any width" do
    dt = Arrow::DataType.decimal128(38, 2)
    decode(Bytes[1, 0, 0, 0, 0xFF, 2, 0, 0, 0, 0x01, 0x00, 9, 0, 0, 0, 0xFF, 0, 0, 0, 0, 0, 0, 0, 0],
      dt, 3, Arrow::Parquet::PhysicalType::ByteArray).should eq([-1_i128, 256_i128, -(1_i128 << 64)])
    (1..20).each do |width|
      data = Bytes.new(width * 2)
      data[width - 1] = 5
      data[width, width].fill(0xFF_u8)
      data[2 * width - 1] = 0xFB
      decode(data, dt, 2, Arrow::Parquet::PhysicalType::FixedLenByteArray, width).should eq([5_i128, -5_i128])
    end
  end

  it "rejects truncated, oversized, and mistyped decimal data" do
    dt = Arrow::DataType.decimal128(38, 2)
    fixed = Arrow::Parquet::PhysicalType::FixedLenByteArray
    variable = Arrow::Parquet::PhysicalType::ByteArray
    expect_raises(IO::EOFError) { decode(Bytes.new(7), dt, 1, Arrow::Parquet::PhysicalType::Int64) }
    expect_raises(IO::EOFError) { decode(Bytes.new(15), dt, 1, fixed, 16) }
    expect_raises(IO::EOFError) { decode(Bytes[4, 0, 0, 0, 1], dt, 1, variable) }
    expect_raises(Arrow::Error, "byte length") { decode(Bytes[0, 0, 0, 0], dt, 1, variable) }
    expect_raises(Arrow::Error, "type_length") { decode(Bytes.new(16), dt, 1, fixed) }
    expect_raises(Arrow::Error, "128 bits") { decode(Bytes.new(17, 1_u8), dt, 1, fixed, 17) }
    expect_raises(Arrow::UnsupportedError) { decode(Bytes.new(8), dt, 1, Arrow::Parquet::PhysicalType::Double) }

    element = Arrow::Parquet::SchemaElement.new("d", Arrow::Parquet::PhysicalType::ByteArray, decimal_precision: 77, decimal_scale: 2)
    expect_raises(Arrow::UnsupportedError, "DECIMAL(77, 2)") { element.to_arrow_field }
    negative = Arrow::Field.new("d", Arrow::DataType.decimal128(5, -2))
    expect_raises(Arrow::UnsupportedError, "negative scales") { Arrow::Parquet::SchemaElement.from_arrow_field(negative) }
  end

  it "refuses to write a value that does not fit its storage" do
    pool = Arrow::MemoryPool.new
    batch = decimal_batch({"d" => {[1_i128 << 40] of Int128?, 9, 2}}, pool)
    expect_raises(Arrow::Error, "does not fit") do
      Arrow::Parquet::Writer.write_batches([batch], batch.schema, IO::Memory.new, pool: pool)
    end
    batch.release
  end

  it "reads the legacy annotation without a LogicalType" do
    io = IO::Memory.new
    w = Arrow::Parquet::Thrift::Writer.new(io)
    w.write_struct_begin
    w.write_i32_field(1_i16, Arrow::Parquet::PhysicalType::Int32.value)
    w.write_i32_field(3_i16, 1)
    w.write_string_field(4_i16, "d")
    w.write_i32_field(6_i16, 5)
    w.write_i32_field(7_i16, 2)
    w.write_i32_field(8_i16, 7)
    w.write_struct_end
    io.rewind
    element = Arrow::Parquet::SchemaElement.read_thrift(Arrow::Parquet::Thrift::Reader.new(io))
    element.to_arrow_field.data_type.should eq(Arrow::DataType.decimal128(7, 2))
  end

  it "prunes row groups by unscaled values only" do
    with_checked_pool do |pool|
      values = [100_i128, -250_i128, nil, 725_i128] of Int128?
      batch = decimal_batch({"a" => {values, 9, 2}, "b" => {values, 18, 2}, "c" => {values, 30, 2}}, pool)
      io = IO::Memory.new
      Arrow::Parquet::Writer.write_batches([batch], batch.schema, io, pool: pool)
      batch.release
      meta = Arrow::Parquet::Reader.read_metadata(io)
      prune = ->(p : Arrow::Predicate) { Arrow::Parquet::RowGroupPruner.can_prune?(meta.row_groups[0], meta.to_arrow_schema, [p]) }

      %w(a b c).each do |name|
        prune.call(Arrow::Predicate.gt(name, 725_i128)).should be_true
        prune.call(Arrow::Predicate.gte(name, 725_i128)).should be_false
        prune.call(Arrow::Predicate.lt(name, -250_i128)).should be_true
        prune.call(Arrow::Predicate.eq(name, 726_i128)).should be_true
        # 7.25 matches a row, although no unscaled value is anywhere near 7.25.
        prune.call(Arrow::Predicate.eq(name, 7.25)).should be_false
        prune.call(Arrow::Predicate.lt(name, -2_i64)).should be_false
      end
    end
  end

  it "refuses scales that Parquet does not have instead of writing files that nobody can read" do
    { {5, 10}, {5, 127}, {38, 39}, {9, -9} }.each do |precision, scale|
      schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.decimal128(precision, scale))])
      expect_raises(Arrow::UnsupportedError, "scale") { Arrow::Parquet::Writer.new(IO::Memory.new, schema) }
    end
    schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.decimal128(5, 5))])
    Arrow::Parquet::Writer.new(IO::Memory.new, schema).abort
  end
end
