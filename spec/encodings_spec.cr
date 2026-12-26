require "./spec_helper"

private alias PQ = Arrow::Parquet

private def plain_strings(values : Array(String)) : Bytes
  io = IO::Memory.new
  values.each do |value|
    io.write_bytes(value.bytesize, IO::ByteFormat::LittleEndian)
    io << value
  end
  io.to_slice
end

private def round_trip(plain : Bytes, encoding : PQ::Encoding, physical : PQ::PhysicalType, count : Int32, type_length : Int32? = nil) : Bytes
  pool = Arrow::MemoryPool.new
  io = IO::Memory.new
  PQ::Encodings.encode(plain, encoding, physical, type_length, io, count)
  buffer, size = PQ::Encodings.decode(io.to_slice, encoding, physical, type_length, count, pool)
  result = buffer.to_slice[0, size].dup
  buffer.release
  pool.live_allocations.should eq(0)
  result
end

describe Arrow::Parquet::Encodings do
  random = Random.new(7)
  sizes = [0, 1, 2, 31, 32, 33, 128, 129, 130, 1000]

  it "round-trips delta encoded integers, including ones whose differences overflow" do
    sizes.each do |size|
      {1, 1000, Int32::MAX}.each do |range|
        ints = Slice(Int32).new(size) { random.rand(-range..range) }
        round_trip(ints.to_unsafe_bytes, :delta_binary_packed, :int32, size).should eq(ints.to_unsafe_bytes)
      end
      longs = Slice(Int64).new(size) { |i| i % 3 == 0 ? Int64::MIN : random.next_int.to_i64 * Int32::MAX }
      round_trip(longs.to_unsafe_bytes, :delta_binary_packed, :int64, size).should eq(longs.to_unsafe_bytes)
    end
  end

  it "decodes the delta example of the Parquet specification" do
    io = IO::Memory.new
    PQ::Encodings.encode(Slice[7, 5, 3, 1, 2, 3, 4, 5].to_unsafe_bytes, :delta_binary_packed, :int32, nil, io)
    # 128 values per block, 4 parts, 8 values, first one 7, minimum delta -2, and 2 bits for the first part.
    io.to_slice[0, 12].should eq(Bytes[0x80, 0x01, 4, 8, 14, 3, 2, 0, 0, 0, 0xC0, 0x3F])
  end

  it "round-trips byte arrays with delta lengths and shared prefixes" do
    sizes.each do |size|
      values = Array.new(size) { |i| i % 7 == 0 ? "" : "key-#{i // 10}-#{"x" * (i % 40)}" }
      plain = plain_strings(values)
      round_trip(plain, :delta_length_byte_array, :byte_array, size).should eq(plain)
      round_trip(plain, :delta_byte_array, :byte_array, size).should eq(plain)
      fixed = Bytes.new(size * 5) { |i| i % 5 < 3 ? 1_u8 : random.rand(4).to_u8 }
      round_trip(fixed, :delta_byte_array, :fixed_len_byte_array, size, 5).should eq(fixed)
    end
  end

  it "keeps the sign of zero in runs of dictionary-encoded values" do
    with_checked_pool do |pool|
      values = Array.new(200) { |i| i < 100 ? -0.0 : 0.0 }
      columns = [
        Arrow::Float64Array.from_values(values, pool: pool), Arrow::Float32Array.from_values(values.map(&.to_f32), pool: pool),
      ] of Arrow::ColumnArray
      schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.float64), Arrow::Field.new("f", Arrow::DataType.float32)])
      batch = Arrow::RecordBatch.new(schema, columns)
      io = IO::Memory.new
      Arrow::Parquet::Writer.write_batches([batch], schema, io, pool, Arrow::Parquet::WriterOptions.new(use_dictionary: true))
      batch.release
      read = Arrow::Parquet::Reader.read_all(io, pool: pool)[0]
      200.times do |i|
        read[0].as(Arrow::Float64Array).raw_value(i).to_s.should eq(values[i].to_s)
        read[1].as(Arrow::Float32Array).raw_value(i).to_s.should eq(values[i].to_s)
      end
      read.release
    end
  end

  it "round-trips split byte streams of every width" do
    { {PQ::PhysicalType::Float, 4}, {PQ::PhysicalType::Double, 8}, {PQ::PhysicalType::Int32, 4}, {PQ::PhysicalType::Int64, 8},
     {PQ::PhysicalType::FixedLenByteArray, 3}, {PQ::PhysicalType::FixedLenByteArray, 16} }.each do |physical, width|
      sizes.each do |size|
        plain = random.random_bytes(size * width)
        round_trip(plain, :byte_stream_split, physical, size, width).should eq(plain)
      end
    end
  end

  it "round-trips RLE booleans" do
    sizes.each do |size|
      {2, 50}.each do |odds|
        plain = Bytes.new((size + 7) // 8)
        size.times { |i| plain[i >> 3] |= 1_u8 << (i & 7) if (odds == 2 ? random.rand(2) : i // odds % 2) == 0 }
        round_trip(plain, :rle, :boolean, size).should eq(plain)
      end
    end
  end

  it "reads runs of every bit width" do
    (1..32).each do |width|
      mask = width == 32 ? UInt32::MAX : (1_u32 << width) - 1
      values = Slice(UInt32).new(200) { random.next_u & mask }
      packed = Bytes.new(25 * width)
      values.each_with_index do |value, i|
        width.times { |b| packed[(i * width + b) >> 3] |= 1_u8 << ((i * width + b) & 7) if value.bit(b) == 1 }
      end
      io = IO::Memory.new
      io.write_byte(80_u8) # 40 repeated values
      IO::ByteFormat::LittleEndian.encode(values[0], word = Bytes.new(4))
      io.write(word[0, (width + 7) // 8])
      io.write_byte(51_u8) # 25 groups of 8 packed ones
      io.write(packed)

      {240, 7, 64}.each do |step|
        reader = PQ::HybridReader.new(io.to_slice, width)
        read = Slice(UInt32).new(240)
        0.step(by: step, to: 239) { |at| reader.read(read.to_unsafe + at, Math.min(step, 240 - at)) }
        read[0, 40].all?(values[0]).should be_true
        read[40, 200].should eq(values)
      end
    end
  end

  it "round-trips levels" do
    {1, 2, 3, 5, 9, 200}.each do |max|
      sizes.each do |size|
        levels = Bytes.new(size) { |i| (i // 60 % 2 == 0 ? random.rand(max + 1) : max).to_u8 }
        io = IO::Memory.new
        PQ::Levels.encode(levels, max, io)
        read = Bytes.new(size)
        PQ::Levels.decode(io.to_slice, max, read.to_unsafe, size)
        read.should eq(levels)
      end
    end
    expect_raises(Arrow::Error, "exceeds 2") { PQ::Levels.decode(Bytes[8, 3], 2, Bytes.new(4).to_unsafe, 4) }
  end

  it "reads the deprecated bit-packed levels, which start from the highest bit" do
    read = Bytes.new(8)
    PQ::Levels.decode_bit_packed(Bytes[0b00000101, 0b00111001, 0b01110111], 7, read.to_unsafe, 8).should eq(3)
    read.should eq(Bytes[0, 1, 2, 3, 4, 5, 6, 7])
  end

  it "rejects damaged data without leaking or reading out of bounds" do
    longs = Slice(Int64).new(500) { |i| i.to_i64 * i }.to_unsafe_bytes
    strings = plain_strings(Array.new(500) { |i| "value-#{i}" })
    pool = Arrow::MemoryPool.new
    cases = [
      {longs, PQ::Encoding::DeltaBinaryPacked, PQ::PhysicalType::Int64}, {strings, PQ::Encoding::DeltaLengthByteArray, PQ::PhysicalType::ByteArray},
      {strings, PQ::Encoding::DeltaByteArray, PQ::PhysicalType::ByteArray}, {longs, PQ::Encoding::ByteStreamSplit, PQ::PhysicalType::Int64},
      {Bytes.new(63, 0x35_u8), PQ::Encoding::Rle, PQ::PhysicalType::Boolean},
    ]
    cases.each do |plain, encoding, physical|
      io = IO::Memory.new
      PQ::Encodings.encode(plain, encoding, physical, nil, io, 500)
      400.times do |round|
        data = io.to_slice.dup
        3.times { data[random.rand(Math.min(data.size, round.even? ? 60 : data.size))] = random.rand(256).to_u8 }
        data = data[0, random.rand(data.size)] if round % 3 == 0
        begin
          PQ::Encodings.decode(data, encoding, physical, nil, 500, pool)[0].release
        rescue Arrow::Error | IO::EOFError
        end
      end
    end
    pool.live_allocations.should eq(0)
  end

  it "refuses encodings that Parquet does not allow for a type" do
    expect_raises(Arrow::UnsupportedError, "does not allow") { PQ::Encodings.decode(Bytes.new(9), :delta_binary_packed, :double, nil, 1) }
    expect_raises(Arrow::UnsupportedError, "does not allow") { PQ::Encodings.encode(Bytes.new(8), :rle, :int64, nil, IO::Memory.new) }
  end
end
