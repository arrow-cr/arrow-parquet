require "./spec_helper"

private alias PQ = Arrow::Parquet

private def samples : Array(Bytes)
  random = Random.new(3)
  words = %w[the parquet format stores nested columns in pages and row groups of tables]
  [
    Bytes.empty, "a".to_slice, "abcdefghijklmnop".to_slice, Bytes.new(100_000, 7_u8), random.random_bytes(70_000),
    Array.new(30_000) { words.sample(random) }.join(' ').to_slice,
    Slice(Int64).new(20_000) { |i| i.to_i64 * 3 }.to_unsafe_bytes.dup,
  ]
end

private def check_damaged(packed : Bytes, size : Int32, & : Bytes, Bytes ->)
  random = Random.new(11)
  100.times do |round|
    data = packed.dup
    3.times { data[random.rand(data.size)] = random.rand(256).to_u8 }
    data = data[0, random.rand(data.size)] if round % 3 == 0
    begin
      yield data, Bytes.new(size)
    rescue Arrow::Error
    end
  end
end

describe Arrow::Parquet::Lz4 do
  it "round-trips blocks and Hadoop frames" do
    samples.each do |raw|
      restored = Bytes.new(raw.size)
      PQ::Lz4.decompress(PQ::Lz4.compress(raw), restored).should eq(raw.size)
      restored.should eq(raw)

      framed = Bytes.new(PQ::Lz4.max_compressed_length(raw.size) + 8)
      size = PQ::Lz4.compress_hadoop(raw, framed)
      restored = Bytes.new(raw.size)
      PQ::Lz4.decompress_hadoop(framed[0, size], restored).should eq(raw.size)
      restored.should eq(raw)
      # Some writers used the same codec number for bare blocks.
      PQ::Lz4.decompress_hadoop(PQ::Lz4.compress(raw), restored).should eq(raw.size)
      restored.should eq(raw)
    end
  end

  it "rejects damaged blocks" do
    check_damaged(PQ::Lz4.compress(samples[5]), samples[5].size) { |data, dst| PQ::Lz4.decompress(data, dst) }
    expect_raises(Arrow::Error, "Corrupt LZ4") { PQ::Lz4.decompress(PQ::Lz4.compress(samples[3]), Bytes.new(99_999)) }
  end
end

describe Arrow::Parquet::Brotli do
  it "round-trips" do
    (samples << Bytes.new(2_000_000) { |i| (i // 9 % 251).to_u8 }).each do |raw|
      restored = Bytes.new(raw.size)
      PQ::Brotli.decompress(PQ::Brotli.compress(raw), restored).should eq(raw.size)
      restored.should eq(raw)
    end
  end

  it "reads the output of the reference encoder, which uses the static dictionary" do
    # brotli -q 11 of the text below
    packed = "G7wA4I2UqeNbD7W93SmXMKjJgdOtLfDI/wokqBtuM/nhRa7kVlUqXCi2/+n1kq3c55AtGHjLUqmvV+GF+EnMUViHGCjkBg=="
    text = "The time of the first World War was a period of government and information. Compressed columns, however, are available from another company with the most important United States University.".to_slice
    restored = Bytes.new(text.size)
    PQ::Brotli.decompress(Base64.decode(packed), restored).should eq(text.size)
    String.new(restored).should eq(String.new(text))
  end

  it "rejects damaged streams" do
    check_damaged(PQ::Brotli.compress(samples[5]), samples[5].size) { |data, dst| PQ::Brotli.decompress(data, dst) }
    expect_raises(Arrow::Error, "Corrupt Brotli") { PQ::Brotli.decompress(PQ::Brotli.compress(samples[3]), Bytes.new(99_999)) }
  end
end

describe "Snappy pages" do
  it "round-trip above the size that is compressed at once" do
    with_checked_pool do |pool|
      raw = Bytes.new((1 << 26) + 100_001)
      block = Random.new(5).random_bytes(5021)
      (0...raw.size).step(block.size) { |at| block[0, Math.min(block.size, raw.size - at)].copy_to(raw + at) }
      column = Arrow::BinaryViewArray.from_values([raw], pool: pool)
      schema = Arrow::Schema.new([Arrow::Field.new("b", column.data_type)])
      batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
      io = IO::Memory.new
      PQ::Writer.write_batches([batch], schema, io, pool, PQ::WriterOptions.new(compression: PQ::Compression::Snappy, use_dictionary: false))
      batch.release
      io.size.should be < 20_000_000
      found = PQ::Reader.read_all(io.rewind, pool: pool)
      (found[0].columns[0].as(Arrow::BinaryViewArray)[0] == raw).should be_true
      found.each(&.release)
    end
  end
end
