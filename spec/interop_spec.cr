require "./spec_helper"

private alias PQ = Arrow::Parquet

private def with_batch(schema : Arrow::Schema, cols : Array(Arrow::ColumnArray), &)
  batch = Arrow::RecordBatch.new(schema, cols)
  begin
    yield batch
  ensure
    batch.release
  end
end

private def one_column(name : String, col : Arrow::ColumnArray, nullable : Bool = true, &)
  schema = Arrow::Schema.new([Arrow::Field.new(name, col.data_type, nullable: nullable)])
  with_batch(schema, [col] of Arrow::ColumnArray) { |batch| yield schema, batch }
end

private def write(batch : Arrow::RecordBatch, schema : Arrow::Schema, pool : Arrow::MemoryPool, options = PQ::WriterOptions.new(compression: PQ::Compression::Uncompressed)) : IO::Memory
  io = IO::Memory.new
  PQ::Writer.write_batches([batch], schema, io, pool, options)
  io.rewind
end

private def fixture(name : String, pool : Arrow::MemoryPool, projection : Array(Int32)? = nil, &)
  ::File.open("#{__DIR__}/fixtures/#{name}") do |file|
    batches = PQ::Reader.read_all(file, pool: pool, projection: projection)
    begin
      yield batches[0]
    ensure
      batches.each(&.release)
    end
  end
end

# Reads `io`, and fails unless that succeeds or raises an `Arrow::Error` without leaking.
private def read_corrupt(io : IO) : Nil
  pool = Arrow::MemoryPool.new(limit_bytes: 64_i64 * 1024 * 1024)
  begin
    PQ::Reader.read_all(io, pool: pool).each(&.release)
  rescue Arrow::Error
  end
  pool.live_allocations.should eq(0)
end

describe "Arrow::Parquet interop" do
  it "keeps dictionary indices in place when a repeat straddles a bit-packed run limit" do
    pool = Arrow::MemoryPool.new
    # 502 distinct-neighbour values, then a repeat of 5 across the 504 value limit.
    values = Array(Int64).new(2000) { |i| 502 <= i % 1000 < 507 ? 9_i64 : (i % 7).to_i64 }
    one_column("id", Arrow::Int64Array.from_values(values, pool: pool)) do |schema, batch|
      io = write(batch, schema, pool, PQ::WriterOptions.new(use_dictionary: true))
      out = PQ::Reader.read_all(io, pool: pool)
      out[0][0].as(Arrow::Int64Array).to_a.should eq(values)
      out.each(&.release)
    end
    pool.live_allocations.should eq(0)
  end

  it "decodes bit-packed indices of every width" do
    (1..32).each do |width|
      {8, 16, 72}.each do |count|
        max = width == 32 ? UInt32::MAX : (1_u32 << width) - 1
        values = Array(UInt32).new(count) { |i| i % 5 == 0 ? max : (i.to_u32 &* 2_654_435_761_u32) & max }
        packed = Bytes.new(1 + count * width // 8)
        packed[0] = ((count // 8) << 1 | 1).to_u8
        values.each_with_index do |v, i|
          width.times { |b| packed[1 + (i * width + b) // 8] |= 1_u8 << ((i * width + b) % 8) if v.bit(b) == 1 }
        end
        {count, count - 3}.each do |wanted|
          decoded = Slice(UInt32).new(count + 1, 7_u32)
          PQ::RleDefLevels.decode_rle_hybrid_indices_bytes(packed, 0, width, wanted, decoded.to_unsafe)
          decoded[0, wanted].to_a.should eq(values.first(wanted))
          decoded[wanted].should eq(7_u32)
        end

        # The last run may end with its last value rather than its last group.
        wanted = count - 3
        decoded = Slice(UInt32).new(count + 1, 7_u32)
        cut = packed[0, 1 + (wanted * width + 7) // 8]
        PQ::RleDefLevels.decode_rle_hybrid_indices_bytes(cut, 0, width, wanted, decoded.to_unsafe)
        decoded[0, wanted].to_a.should eq(values.first(wanted))
        decoded[wanted].should eq(7_u32)
        expect_raises(Arrow::Error, "EOF") do
          PQ::RleDefLevels.decode_rle_hybrid_indices_bytes(cut[0, cut.size - 1], 0, width, wanted, decoded.to_unsafe)
        end
      end
    end
  end

  it "keeps values and bounds of integers narrower than their physical type" do
    pool = Arrow::MemoryPool.new
    {1, 512, 513, 1500}.each do |count|
      i8 = Array(Int8?).new(count) { |i| i % 7 == 3 ? nil : (i % 200 - 100).to_i8 }
      u32 = Array(UInt32?).new(count) { |i| i % 7 == 3 ? nil : UInt32::MAX - i }
      u64 = Array(UInt64).new(count) { |i| UInt64::MAX - i }
      schema = Arrow::Schema.new([
        Arrow::Field.new("i8", Arrow::DataType.int8),
        Arrow::Field.new("u32", Arrow::DataType.uint32),
        Arrow::Field.new("u64", Arrow::DataType.uint64, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int8Array.from_nullable(i8, pool: pool),
        Arrow::UInt32Array.from_nullable(u32, pool: pool),
        Arrow::UInt64Array.from_values(u64, pool: pool),
      ] of Arrow::ColumnArray)
      io = write(batch, schema, pool, PQ::WriterOptions.new(use_dictionary: false))
      out = PQ::Reader.read_all(io, pool: pool)
      out[0][0].as(Arrow::Int8Array).to_a.should eq(i8)
      out[0][1].as(Arrow::UInt32Array).to_a.should eq(u32)
      out[0][2].as(Arrow::UInt64Array).to_a.should eq(u64)
      io.rewind
      stats = PQ::Reader.read_metadata(io).row_groups[0].columns.map(&.statistics.not_nil!)
      IO::ByteFormat::LittleEndian.decode(Int32, stats[0].min_value.not_nil!).should eq(i8.compact.min)
      IO::ByteFormat::LittleEndian.decode(Int32, stats[0].max_value.not_nil!).should eq(i8.compact.max)
      IO::ByteFormat::LittleEndian.decode(UInt32, stats[1].min_value.not_nil!).should eq(u32.compact.min)
      IO::ByteFormat::LittleEndian.decode(UInt64, stats[2].max_value.not_nil!).should eq(UInt64::MAX)
      out.each(&.release)
      batch.release
    end
    pool.live_allocations.should eq(0)
  end

  it "reads the RLE booleans that pyarrow writes by default" do
    pool = Arrow::MemoryPool.new
    fixture("pyarrow_bool_rle.parquet", pool) do |batch|
      bools, required = batch[0].as(Arrow::BooleanArray), batch[1].as(Arrow::BooleanArray)
      40.times do |i|
        bools[i].should eq(i % 7 == 3 ? nil : i % 3 == 0)
        required[i].should eq(i >= 20)
      end
    end
    pool.live_allocations.should eq(0)
  end

  it "reads DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT and DELTA_BYTE_ARRAY pages of pyarrow" do
    pool = Arrow::MemoryPool.new
    fixture("pyarrow_delta_bss.parquet", pool) do |batch|
      batch[0].as(Arrow::Int32Array).to_a.should eq((0...40).to_a)
      batch[1].as(Arrow::Float64Array).to_a.should eq(Array.new(40) { |i| i / 2 })
      batch[2].as(Arrow::Utf8ViewArray).to_a.should eq(Array.new(40) { |i| "k#{i}" })
    end
    pool.live_allocations.should eq(0)
  end

  it "raises for repeated, nested and mislabelled columns" do
    int = PQ::PhysicalType::Int32
    expect_raises(Arrow::UnsupportedError, "Repeated") do
      PQ::SchemaElement.new("xs", int, PQ::Repetition::Repeated).to_arrow_field
    end
    expect_raises(Arrow::UnsupportedError, "Nested") do
      PQ::SchemaElement.new("xs", nil, PQ::Repetition::Optional, num_children: 1).to_arrow_field
    end
    expect_raises(Arrow::UnsupportedError, "stores") do
      PQ::SchemaElement.new("t", int, PQ::Repetition::Optional, logical_ts_unit: Arrow::TimeUnit::Microsecond).to_arrow_field
    end
  end

  it "records whether timestamps are UTC, and scales seconds to milliseconds" do
    pool = Arrow::MemoryPool.new
    units = [Arrow::TimeUnit::Second, Arrow::TimeUnit::Millisecond, Arrow::TimeUnit::Microsecond, Arrow::TimeUnit::Nanosecond]
    units.each do |unit|
      {nil, "UTC"}.each do |zone|
        type = Arrow::DataType.timestamp(unit, zone)
        col = Arrow::PrimitiveArray(Int64).from_nullable([1_i64, nil, -5_i64], pool: pool, data_type: type)
        one_column("at", col) do |schema, batch|
          out = PQ::Reader.read_all(write(batch, schema, pool), pool: pool)
          stored = unit.second? ? Arrow::TimeUnit::Millisecond : unit
          factor = unit.second? ? 1000 : 1
          out[0].schema[0].data_type.should eq(Arrow::DataType.timestamp(stored, zone))
          out[0][0].as(Arrow::Int64Array).to_a.should eq([factor, nil, -5 * factor])
          out.each(&.release)
        end
      end
    end
    pool.live_allocations.should eq(0)

    legacy = PQ::SchemaElement.new("t", PQ::PhysicalType::Int64, converted_type: PQ::ConvertedType::TimestampMillis)
    legacy.to_arrow_field.data_type.timezone.should eq("UTC")
  end

  it "writes signed zero bounds as -0.0 and +0.0, and leaves out huge ones" do
    pool = Arrow::MemoryPool.new
    { {[0.0, 1.0], -0.0, 1.0}, {[-1.0, -0.0], -1.0, 0.0}, {[0.0, nil, -0.0], -0.0, 0.0} }.each do |values, low, high|
      one_column("x", Arrow::Float64Array.from_nullable(values.map(&.as(Float64?)), pool: pool)) do |schema, batch|
        stats = PQ::Reader.read_metadata(write(batch, schema, pool)).row_groups[0].columns[0].statistics.not_nil!
        stats.min_value.should eq(PQ::PlainCodec.encode_scalar_bytes(low))
        stats.max_value.should eq(PQ::PlainCodec.encode_scalar_bytes(high))
      end
    end

    one_column("s", Arrow::Utf8ViewArray.from_values(["a", "b" * 5000], pool: pool)) do |schema, batch|
      stats = PQ::Reader.read_metadata(write(batch, schema, pool)).row_groups[0].columns[0].statistics.not_nil!
      stats.min_value.should be_nil
      stats.max_value.should be_nil
      stats.null_count.should eq(0)
    end
    pool.live_allocations.should eq(0)
  end

  it "does not prune on deprecated bounds of columns with another sort order" do
    schema = Arrow::Schema.new([Arrow::Field.new("s", Arrow::DataType.utf8_view), Arrow::Field.new("i", Arrow::DataType.int32)])
    chunks = ["s", "i"].map do |name|
      physical = name == "s" ? PQ::PhysicalType::ByteArray : PQ::PhysicalType::Int32
      # As signed bytes, "é" sorts before "a", which is how old writers got these bounds.
      min, max = name == "s" ? {"é".to_slice, "a".to_slice} : {Bytes[1, 0, 0, 0], Bytes[2, 0, 0, 0]}
      PQ::ColumnChunkMeta.new(
        physical, [PQ::Encoding::Plain], [name], PQ::Compression::Uncompressed, 2_i64, 1_i64, 1_i64, 4_i64,
        PQ::ColumnStatistics.new(min, max, 0_i64, legacy_order: true),
      )
    end
    rg = PQ::RowGroupMeta.new(chunks, 1_i64, 2_i64)
    PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.eq("s", "é")]).should be_false
    PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.eq("i", 3_i32)]).should be_true
  end

  it "keeps NaN rows that a negated comparison matches" do
    pool = Arrow::MemoryPool.new
    one_column("x", Arrow::Float64Array.from_values([1.0, Float64::NAN], pool: pool)) do |schema, batch|
      rg = PQ::Reader.read_metadata(write(batch, schema, pool)).row_groups[0]
      # We leave out the bounds, but others write those of the remaining values.
      stats = rg.columns[0].statistics.not_nil!
      {stats.min_value, stats.max_value, stats.null_count, stats.nan_count}.should eq({nil, nil, 0, 1})
      PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.gt("x", 5.0)]).should be_false
      one = PQ::PlainCodec.encode_scalar_bytes(1.0)
      chunk = rg.columns[0]
      chunk.statistics = PQ::ColumnStatistics.new(one, one, 0_i64)
      rg.columns[0] = chunk
      PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.gt("x", 5.0)]).should be_true
      PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.lt("x", 5.0).not]).should be_false
      PQ::RowGroupPruner.can_prune?(rg, schema, [Arrow::Predicate.gt("x", 0.0).not]).should be_false
    end
    pool.live_allocations.should eq(0)
  end

  it "probes Float32 Bloom filters with values outside their range" do
    filter = PQ::SplitBlockBloomFilter.for_expected_ndv(8_i64, 0.01)
    PQ::RowGroupPruner.bloom_might_contain?(filter, 1e300, Arrow::DataType.float32).should be_false
  end

  it "keeps the row count when no columns are projected" do
    pool = Arrow::MemoryPool.new
    one_column("x", Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)) do |schema, batch|
      out = PQ::Reader.read_all(write(batch, schema, pool), pool: pool, projection: [] of Int32)
      out.sum(&.row_count).should eq(3)
      out.each(&.release)

      store = ObjectStore::MemoryObjectStore.new
      store.put("x.parquet", write(batch, schema, pool).to_slice)
      out = PQ::Reader.read_all(store, "x.parquet", pool: pool, limit: Int64::MAX)
      out.sum(&.row_count).should eq(3)
      out.each(&.release)
    end
    pool.live_allocations.should eq(0)
  end

  it "refuses to write columns that would corrupt the file" do
    pool = Arrow::MemoryPool.new
    required = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int32, nullable: false)])
    wide = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64)])
    one_column("x", Arrow::Int32Array.from_nullable([1, nil], pool: pool)) do |_, batch|
      expect_raises(Arrow::SchemaError, "nulls") { write(batch, required, pool) }
      expect_raises(Arrow::SchemaError, "declares") { write(batch, wide, pool) }
    end
    expect_raises(ArgumentError, "row_group_size") { PQ::WriterOptions.new(row_group_size: 0) }
    pool.live_allocations.should eq(0)
  end

  it "splits row groups whose pages would be too large to read back" do
    pool = Arrow::MemoryPool.new
    text = "x" * (1024 * 1024)
    one_column("s", Arrow::Utf8ViewArray.from_values(Array.new(300, text), pool: pool)) do |schema, batch|
      meta = PQ::Reader.read_metadata(write(batch, schema, pool, PQ::WriterOptions.new(use_dictionary: true)))
      meta.num_rows.should eq(300)
      meta.row_groups.map(&.num_rows).should eq([150, 150])
    end
    pool.live_allocations.should eq(0)
  end

  it "bounds Thrift nesting, lengths and collections" do
    nested = Bytes.new(100_000, 0x1C_u8) # one struct field after another
    expect_raises(Arrow::Error, "deeply") { PQ::Thrift::Reader.new(IO::Memory.new(nested)).skip(PQ::Thrift::STRUCT) }
    lists = Bytes.new(100_000, 0x19_u8) # lists of one list
    expect_raises(Arrow::Error, "deeply") { PQ::Thrift::Reader.new(IO::Memory.new(lists)).skip(PQ::Thrift::LIST) }
    huge = Bytes[0xFF, 0xFF, 0xFF, 0xFF, 0x07]
    expect_raises(Arrow::Error, "binary length") { PQ::Thrift::Reader.new(IO::Memory.new(huge)).read_binary }

    # Booleans in lists take a byte each: skipping [true, false] must reach the 7.
    reader = PQ::Thrift::Reader.new(IO::Memory.new(Bytes[0x21, 1, 2, 14]))
    reader.skip(PQ::Thrift::LIST)
    reader.read_i32.should eq(7)

    io = IO::Memory.new
    writer = PQ::Thrift::Writer.new(io)
    writer.write_zigzag_i32(Int32::MIN)
    writer.write_zigzag_i64(-3_i64)
    reader = PQ::Thrift::Reader.new(io.rewind)
    reader.read_i32.should eq(Int32::MIN)
    reader.read_i64.should eq(-3)
  end

  it "raises on truncated level, index and boolean data" do
    pool = Arrow::MemoryPool.new
    levels = PQ::RleDefLevels
    expect_raises(Arrow::Error) { levels.decode_raw(Bytes[4, 1], 10, pool) }   # 2 of 10 values
    expect_raises(Arrow::Error) { levels.decode_raw(Bytes[20], 10, pool) }     # run without its value
    expect_raises(Arrow::Error) { levels.decode_raw(Bytes[5, 255], 10, pool) } # 1 of 2 groups
    indices = uninitialized UInt32[16]
    expect_raises(Arrow::Error, "bit width") { levels.decode_rle_hybrid_indices_bytes(Bytes.new(99, 3_u8), 1, 40, 16, indices.to_unsafe) }
    expect_raises(Arrow::Error) { levels.decode_rle_hybrid_indices_bytes(Bytes[1, 32], 1, 1, 16, indices.to_unsafe) }
    expect_raises(IO::EOFError) { PQ::PlainCodec.decode_column_bytes(Bytes[1], Arrow::DataType.boolean, 9, nil, pool) }
    pool.live_allocations.should eq(0)
  end

  it "survives mutated and truncated files without leaking" do
    pool = Arrow::MemoryPool.new
    rnd = Random.new(7)
    schema = Arrow::Schema.new([
      Arrow::Field.new("i", Arrow::DataType.int64), Arrow::Field.new("s", Arrow::DataType.utf8_view),
      Arrow::Field.new("b", Arrow::DataType.boolean), Arrow::Field.new("n", Arrow::DataType.int8, nullable: false),
    ])
    cols = [
      Arrow::Int64Array.from_nullable(Array.new(50) { |i| i % 5 == 0 ? nil : (i % 9).to_i64 }, pool: pool),
      Arrow::Utf8ViewArray.from_nullable(Array.new(50) { |i| i % 4 == 0 ? nil : "value number #{i % 6}" }, pool: pool),
      Arrow::BooleanArray.from_nullable(Array.new(50) { |i| i % 3 == 0 ? nil : i.even? }, pool: pool),
      Arrow::Int8Array.from_values(Array.new(50, &.to_i8), pool: pool),
    ] of Arrow::ColumnArray
    with_batch(schema, cols) do |batch|
      {PQ::Compression::Uncompressed, PQ::Compression::Snappy, PQ::Compression::Gzip, PQ::Compression::Zstd}.each do |codec|
        {1, 2}.each do |version|
          bytes = write(batch, schema, pool, PQ::WriterOptions.new(compression: codec, use_dictionary: version == 1, data_page_version: version)).to_slice
          300.times do
            copy = bytes.dup
            rnd.rand(1..4).times { copy[rnd.rand(copy.size)] = rnd.rand(UInt8) }
            read_corrupt(IO::Memory.new(copy))
          end
          (0...bytes.size).step(17) { |size| read_corrupt(IO::Memory.new(bytes[0, size])) }
        end
      end
    end
    pool.live_allocations.should eq(0)
  end
end
