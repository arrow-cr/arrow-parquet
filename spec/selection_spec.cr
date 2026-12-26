require "./spec_helper"

private ROWS = 700

private def prim(type : T.class, dt : Arrow::DataType, values : Array(T?), pool) : {Arrow::DataType, Arrow::ColumnArray} forall T
  {dt, Arrow::PrimitiveArray(T).from_nullable(values, pool: pool, data_type: dt).as(Arrow::ColumnArray)}
end

# One column of every type the reader supports, with `distinct` different values
# and optionally NULLs.
private def columns(pool : Arrow::MemoryPool, rng : Random, distinct : Int32, nulls : Bool) : Hash(String, {Arrow::DataType, Arrow::ColumnArray})
  ints = Array.new(ROWS) { nulls && rng.rand(6) == 0 ? nil : rng.rand(distinct) }
  text = ints.map(&.try { |v| v.odd? ? "s#{v}" : "a string too long to be stored inline #{v}" })
  dt = Arrow::DataType
  {
    "i8"    => prim(Int8, dt.int8, ints.map(&.try { |v| (v % 120).to_i8 }), pool),
    "i16"   => prim(Int16, dt.int16, ints.map(&.try(&.to_i16)), pool),
    "i32"   => prim(Int32, dt.int32, ints.map(&.try(&.to_i32)), pool),
    "i64"   => prim(Int64, dt.int64, ints.map(&.try { |v| v.to_i64 * -5_000_000_000 }), pool),
    "u32"   => prim(UInt32, dt.uint32, ints.map(&.try { |v| UInt32::MAX - v }), pool),
    "u64"   => prim(UInt64, dt.uint64, ints.map(&.try { |v| UInt64::MAX - v }), pool),
    "f32"   => prim(Float32, dt.float32, ints.map(&.try(&./(3).to_f32)), pool),
    "f64"   => prim(Float64, dt.float64, ints.map(&.try(&./(7))), pool),
    "date"  => prim(Int32, dt.date32, ints.map(&.try(&.to_i32)), pool),
    "bool"  => {dt.boolean, Arrow::BooleanArray.from_nullable(ints.map(&.try(&.odd?)), pool: pool).as(Arrow::ColumnArray)},
    "text"  => {dt.utf8_view, Arrow::Utf8ViewArray.from_nullable(text, pool: pool).as(Arrow::ColumnArray)},
    "short" => {dt.utf8_view, Arrow::Utf8ViewArray.from_nullable(ints.map(&.try(&.to_s)), pool: pool).as(Arrow::ColumnArray)},
    "d9"    => {dt.decimal128(9, 2), Arrow::Decimal128Array.from_nullable(ints.map(&.try(&.to_i128)), pool: pool, data_type: dt.decimal128(9, 2)).as(Arrow::ColumnArray)},
    "d18"   => {dt.decimal128(18, 2), Arrow::Decimal128Array.from_nullable(ints.map(&.try { |v| v.to_i128 * -1_000_000_000_000 }), pool: pool, data_type: dt.decimal128(18, 2)).as(Arrow::ColumnArray)},
    "d38"   => {dt.decimal128(38, 2), Arrow::Decimal128Array.from_nullable(ints.map(&.try { |v| v.to_i128 * 10_i128**30 }), pool: pool, data_type: dt.decimal128(38, 2)).as(Arrow::ColumnArray)},
  }
end

private def values(col : Arrow::ColumnArray) : Array(String)
  case col
  when Arrow::Decimal128Array then Array.new(col.length) { |i| col.null?(i) ? "" : col.values_ptr[i].to_s }
  when Arrow::Utf8ViewArray   then Array.new(col.length) { |i| col[i].to_s }
  when Arrow::BooleanArray    then Array.new(col.length) { |i| col[i].to_s }
  else                             Array.new(col.length) { |i| col.null?(i) ? "" : Arrow::Parquet::PlainCodec.encode_scalar_bytes(raw(col, i)).hexstring }
  end
end

private def raw(col : Arrow::ColumnArray, i : Int32)
  case col
  when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
       Arrow::UInt32Array, Arrow::UInt64Array, Arrow::Float32Array, Arrow::Float64Array
    col.values_ptr[i]
  else
    raise "unexpected #{col.class}"
  end
end

private def selections(rng : Random, rows : Int32) : Array(Slice(UInt32))
  all = (0_u32...rows.to_u32).to_a
  picks = [[] of UInt32, [0_u32], [rows.to_u32 - 1], all]
  [0.01, 0.1, 0.4, 0.95].each { |share| picks << all.select { rng.rand < share } }
  picks.map { |pick| Slice.new(pick.to_unsafe, pick.size) }
end

private def write(cols : Hash(String, {Arrow::DataType, Arrow::ColumnArray}), pool, options, nullable : Bool, copies = 1) : IO::Memory
  schema = Arrow::Schema.new(cols.map { |name, (dt, _)| Arrow::Field.new(name, dt, nullable: nullable) })
  batch = Arrow::RecordBatch.new(schema, cols.values.map(&.[1]))
  io = IO::Memory.new
  Arrow::Parquet::Writer.write_batches(Array.new(copies, batch), schema, io, pool: pool, options: options)
  batch.release
  io
end

private def check(io, chunk, field, pool, rng, rows)
  full = Arrow::Parquet::Reader.read_column_chunk(io, chunk, field, pool)
  expected = values(full)
  full.release
  expected.size.should eq(rows)
  selections(rng, rows).each do |rows_wanted|
    col = Arrow::Parquet::Reader.read_column_chunk(io, chunk, field, pool, selection: rows_wanted)
    begin
      col.data_type.should eq(field.data_type)
      values(col).should eq(rows_wanted.map { |r| expected[r] }.to_a)
    ensure
      col.release
    end
  end
end

describe "Arrow::Parquet::Reader.read_column_chunk with a selection" do
  [1, 2].each do |page_version|
    [false, true].each do |dictionary|
      it "matches a full read for every type (page v#{page_version}, dictionary: #{dictionary})" do
        with_checked_pool do |pool|
          rng = Random.new(page_version)
          [Arrow::Parquet::Compression::Uncompressed, Arrow::Parquet::Compression::Snappy].each do |codec|
            [2, 30, 400].each do |distinct|
              [false, true].each do |nulls|
                options = Arrow::Parquet::WriterOptions.new(compression: codec, use_dictionary: dictionary, data_page_version: page_version)
                io = write(columns(pool, rng, distinct, nulls), pool, options, nullable: true)
                meta = Arrow::Parquet::Reader.read_metadata(io)
                schema = meta.to_arrow_schema
                schema.size.times { |c| check(io, meta.row_groups[0].columns[c], schema[c], pool, rng, ROWS) }
              end
            end
          end
        end
      end
    end
  end

  it "selects across several pages, skipping those without selected rows" do
    with_checked_pool do |pool|
      rng = Random.new(9)
      options = Arrow::Parquet::WriterOptions.new(compression: Arrow::Parquet::Compression::Snappy, row_group_size: ROWS)
      %w(i64 text).each do |name|
        cols = columns(pool, rng, 400, true)
        io = write(cols.select(name), pool, options, nullable: true, copies: 3)
        cols.each { |other, (_, col)| col.release unless other == name }
        meta = Arrow::Parquet::Reader.read_metadata(io)
        meta.row_groups.size.should eq(3)
        # The pages of a one-column file are contiguous, so they can be read as one chunk.
        chunk = meta.row_groups[0].columns[0]
        chunk.num_values = 3_i64 * ROWS
        check(io, chunk, meta.to_arrow_schema[0], pool, rng, 3 * ROWS)
      end
    end
  end

  it "rejects rows outside the chunk" do
    with_checked_pool do |pool|
      cols = columns(pool, Random.new(1), 5, false)
      io = write(cols, pool, Arrow::Parquet::WriterOptions.new, nullable: false)
      meta = Arrow::Parquet::Reader.read_metadata(io)
      expect_raises(Arrow::IndexOutOfBoundsError) do
        Arrow::Parquet::Reader.read_column_chunk(io, meta.row_groups[0].columns[0], meta.to_arrow_schema[0], pool, selection: Slice[1_u32, ROWS.to_u32])
      end
    end
  end

  it "raises on truncated dictionary indices instead of reading past them" do
    with_checked_pool do |pool|
      dict = Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)
      rows = Arrow::Parquet::Reader::PageRows.new(Slice[60_u32], 0_u32)
      sc = Arrow::Parquet::Reader::Scratch.acquire
      io = write(columns(pool, Random.new(1), 5, false), pool, Arrow::Parquet::WriterOptions.new, nullable: false)
      chunk = Arrow::Parquet::Reader.read_metadata(io).row_groups[0].columns[0]
      # A bit width of 1, then runs that stop before row 60.
      [Bytes[1], Bytes[1, 0x80], Bytes[1, 17, 0], Bytes[1, 20, 1], Bytes[40, 3]].each do |data|
        expect_raises(Arrow::Error) do
          Arrow::Parquet::SelectiveDecoder.decode(data, Arrow::Parquet::Encoding::RleDictionary, chunk, Arrow::DataType.int64, 512, dict, pool, sc, rows)
        end
      end
      # A last run may be cut off after its last value, here row 63 of 72.
      cut = Bytes[1, 19, 0, 0, 0, 0, 0, 0, 0, 16]
      found = Arrow::Parquet::SelectiveDecoder.decode(cut, Arrow::Parquet::Encoding::RleDictionary, chunk, Arrow::DataType.int64, 512, dict, pool, sc, rows)
      found.as(Arrow::Int64Array).to_a.should eq([2_i64])
      found.try(&.release)
      sc.close
      dict.release
    end
  end
end

describe "Arrow::Parquet::RowGroupPruner.column_range" do
  it "returns the smallest and largest value, or nil without usable statistics" do
    with_checked_pool do |pool|
      cols = {
        "n"    => {Arrow::DataType.int64, Arrow::Int64Array.from_nullable([5_i64, nil, -3_i64], pool: pool).as(Arrow::ColumnArray)},
        "none" => {Arrow::DataType.int64, Arrow::Int64Array.from_nullable([nil, nil, nil] of Int64?, pool: pool).as(Arrow::ColumnArray)},
        "dec"  => {Arrow::DataType.decimal128(9, 2), Arrow::Decimal128Array.from_nullable([1_i128, 2_i128, nil], pool: pool, data_type: Arrow::DataType.decimal128(9, 2)).as(Arrow::ColumnArray)},
      }
      io = write(cols, pool, Arrow::Parquet::WriterOptions.new, nullable: true)
      meta = Arrow::Parquet::Reader.read_metadata(io)
      ranges = Array.new(3) { |c| Arrow::Parquet::RowGroupPruner.column_range(meta.row_groups[0], meta.to_arrow_schema, c) }
      ranges.should eq([{-3_i64, 5_i64}, nil, nil])
    end
  end
end
