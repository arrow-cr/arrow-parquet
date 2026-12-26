require "./spec_helper"
require "../src/arrow/parquet/crc32"

private alias Crc = Arrow::Parquet::Crc32

describe Arrow::Parquet::Crc32 do
  it "knows the checksum of gzip" do
    Crc.update("123456789".to_slice).should eq(0xCBF43926_u32)
    Crc.update(Bytes.empty, 7_u32).should eq(7)
    Crc.update("6789".to_slice, Crc.update("12345".to_slice)).should eq(0xCBF43926_u32)
  end

  it "folds bytes of any size and alignment into the same checksum" do
    random = Random.new(1)
    bytes = random.random_bytes(4096)
    (0..700).each do |size|
      part = bytes[random.rand(64), size]
      crc = random.rand(UInt32)
      expected = size == 0 ? crc : Digest::CRC32.update(part, crc)
      Crc.update(part, crc).should eq(expected)
      # Whether or not it is what is used here.
      Crc.fold(part, crc).should eq(expected) if size >= 64 && Crc.supported?
    end
  end
end

describe Arrow::Parquet::Bounds do
  it "finds the least and greatest of any number of values, and NaN" do
    random = Random.new(2)
    {% for type in %w(i8 u8 i16 u16 i32 u32 i64 u64 f32 f64) %}
      (1..70).each do |count|
        values = Slice.new(count) { (random.rand(2000) - 1000).to_{{ type.id }}! }
        Arrow::Parquet::Bounds.of(values.to_unsafe, count).should eq({values.min, values.max})
        {% if type.starts_with?("f") %}
          values[random.rand(count)] = 0.to_{{ type.id }} / 0
          Arrow::Parquet::Bounds.of(values.to_unsafe, count).map(&.nan?).should eq({true, true})
        {% end %}
      end
    {% end %}
  end
end

describe Arrow::Parquet::RleDefLevels do
  it "does not walk through more bit-packed groups than there are values" do
    # A run that claims 2^31 - 1 groups for ten values
    levels = Bytes[0xFF, 0xFF, 0xFF, 0xFF, 0x0F, 0b01010101, 0b11, 0, 0]
    pool = Arrow::MemoryPool.new
    start = Time.instant
    2.times do
      validity, valid = Arrow::Parquet::RleDefLevels.decode_raw(levels, 10, pool)
      valid.should eq(6)
      validity.not_nil!.release
    end
    # A run that starts within a byte
    validity, valid = Arrow::Parquet::RleDefLevels.decode_raw(Bytes[0x06, 1] + levels, 10, pool)
    valid.should eq(7)
    validity.not_nil!.release
    (Time.instant - start).should be < 1.second
    pool.live_allocations.should eq(0)
  end
end
