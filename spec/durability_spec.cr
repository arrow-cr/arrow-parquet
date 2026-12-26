require "./spec_helper"
require "../src/arrow-parquet/encryption"

private alias PQ = Arrow::Parquet

# Fails in one of its writes, after it took a part of the bytes, and maybe in all after it.
private class FailingIO < IO
  getter bytes = IO::Memory.new
  getter writes = 0

  def initialize(@fail_at : Int32, @part : Float64 = 0.0, @once : Bool = false)
  end

  def write(slice : Bytes) : Nil
    call = @writes
    @writes += 1
    if call == @fail_at || (call > @fail_at >= 0 && !@once)
      @bytes.write(slice[0, (slice.size * @part).to_i])
      raise IO::Error.new("disk full")
    end
    @bytes.write(slice)
  end

  def read(slice : Bytes) : Int32
    raise IO::Error.new("write-only")
  end
end

private def batches(pool) : Array(Arrow::RecordBatch)
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("name", Arrow::DataType.utf8_view),
    Arrow::Field.new("tags", Arrow::DataType.list(Arrow::DataType.int64)),
  ])
  Array.new(3) do |k|
    Arrow::RecordBatch.new(schema, [
      Arrow::Int64Array.from_values(Array.new(40) { |i| (k * 40 + i).to_i64 }, pool: pool),
      Arrow::Utf8ViewArray.from_nullable(Array.new(40) { |i| i % 7 == 0 ? nil : "a longer name #{i % 9}" }, pool: pool),
      Arrow::ListArray.from_int64_lists(Array.new(40) { |i| i % 5 == 0 ? nil : Array.new(i % 3, &.to_i64) }, pool: pool),
    ] of Arrow::ColumnArray)
  end
end

private def readable_rows(io : IO::Memory, decryption, pool) : Int32?
  io.rewind
  found = PQ::Reader.read_all(io, pool: pool, metadata: PQ::Reader.read_metadata(io, decryption))
  found.sum(&.row_count).tap { found.each(&.release) }
rescue Arrow::Error | IO::Error
  nil
end

describe "Parquet files whose writing failed" do
  key = "0123456789012345".to_slice
  {
    "plain"     => nil,
    "encrypted" => PQ::FileEncryption.new(key),
    "signed"    => PQ::FileEncryption.new(key, plaintext_footer: true),
  }.each do |name, encryption|
    it "cannot be read, whichever write it was (#{name})" do
      with_checked_pool do |pool|
        source = batches(pool)
        decryption = encryption && PQ::FileDecryption.new(key)
        options = PQ::WriterOptions.new(row_group_size: 50, page_size: 300, bloom_filter_columns: ["name"], encryption: encryption)
        whole = FailingIO.new(-1)
        PQ::Writer.write_batches(source, source[0].schema, whole, pool, options)
        readable_rows(whole.bytes, decryption, pool).should eq(120)
        whole.writes.should be > 40

        whole.writes.times do |call|
          {0.0, 0.6}.each do |part|
            {true, false}.each do |once|
              io = FailingIO.new(call, part, once)
              expect_raises(IO::Error, "disk full") { PQ::Writer.write_batches(source, source[0].schema, io, pool, options) }
              readable_rows(io.bytes, decryption, pool).should be_nil

              # Neither can one that somebody goes on with in spite of the error.
              io = FailingIO.new(call, part, once)
              failures = 0
              if writer = (PQ::Writer.new(io, source[0].schema, pool, options) rescue nil)
                source.each do |batch|
                  writer.write(batch)
                rescue IO::Error | Arrow::Error
                  failures += 1
                end
                2.times do
                  writer.close
                rescue IO::Error | Arrow::Error
                  failures += 1
                end
                failures.should be > 1
                expect_raises(Arrow::Error, /closed/) { writer.flush }
              end
              readable_rows(io.bytes, decryption, pool).should be_nil
            end
          end
        end
        source.each(&.release)
      end
    end
  end

  it "cannot be finished after a batch that does not fit" do
    with_checked_pool do |pool|
      source = batches(pool)
      other = Arrow::RecordBatch.new(
        Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)]),
        [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray,
      )
      io = IO::Memory.new
      writer = PQ::Writer.new(io, source[0].schema, pool, PQ::WriterOptions.new(row_group_size: 41))
      writer.write(source[0])
      expect_raises(Arrow::Error) { writer.write(other) }
      expect_raises(Arrow::Error, /closed/) { writer.write(source[1]) }
      expect_raises(Arrow::Error, /closed/) { writer.close }
      readable_rows(io, nil, pool).should be_nil
      source.each(&.release)
      other.release
    end
  end

  it "does not believe a footer about the number of rows" do
    with_checked_pool do |pool|
      source = batches(pool)
      io = IO::Memory.new
      PQ::Writer.write_batches(source, source[0].schema, io, pool, PQ::WriterOptions.new(row_group_size: 40))
      source.each(&.release)
      bytes = io.to_slice
      body = bytes[0, bytes.size - 8 - IO::ByteFormat::LittleEndian.decode(UInt32, bytes[-8, 4])]
      read = ->(change : PQ::FileMetaData -> PQ::FileMetaData) do
        meta = change.call(PQ::Reader.read_metadata(io))
        footer = IO::Memory.new
        meta.write_thrift(PQ::Thrift::Writer.new(footer))
        file = IO::Memory.new
        file.write(body)
        file.write(footer.to_slice)
        file.write_bytes(footer.size.to_u32, IO::ByteFormat::LittleEndian)
        file << "PAR1"
        PQ::Reader.read_metadata(file).num_rows
      end

      read.call(->(meta : PQ::FileMetaData) { meta }).should eq(120)
      # What old writers did
      read.call(->(meta : PQ::FileMetaData) { meta.num_rows = 0_i64; meta }).should eq(120)
      expect_raises(Arrow::Error, "claims 121 rows, but its row groups have 120") do
        read.call(->(meta : PQ::FileMetaData) { meta.num_rows = 121_i64; meta })
      end
      expect_raises(Arrow::Error, "claims 120 rows, but its row groups have 80") do
        read.call(->(meta : PQ::FileMetaData) { meta.row_groups.pop; meta })
      end
      # A list has a value more for each row that has more than one.
      {0, 1, 2}.each do |column|
        {-30, -1, 1}.each do |more|
          change = ->(meta : PQ::FileMetaData) do
            group = meta.row_groups[1]
            chunk = group.columns[column]
            chunk.num_values += more
            group.columns[column] = chunk
            meta
          end
          if column == 2 && more > -30
            read.call(change).should eq(120)
          else
            expect_raises(Arrow::Error, /has \d+ values in 40 rows/) { read.call(change) }
          end
        end
      end
    end
  end

  it "closes the stream that it was to write in any case" do
    with_checked_pool do |pool|
      source = batches(pool)
      refused = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.struct_type([] of {String, Arrow::DataType}))])
      {source[0].schema, refused}.each do |given|
        {-1, 0, 2}.each do |fail_at|
          stream = WatchedStream.new(given, source)
          begin
            PQ::Writer.write_stream(stream, FailingIO.new(fail_at), pool)
          rescue IO::Error | Arrow::Error
          end
          stream.closed?.should be_true
        end
      end
      source.each(&.release)
    end
  end
end

private class WatchedStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema
  getter? closed = false

  def initialize(@schema, batches : Array(Arrow::RecordBatch))
    @batches = batches.dup
  end

  def next_batch : Arrow::RecordBatch?
    @batches.shift?.try(&.retain)
  end

  def close : Nil
    @closed = true
  end
end

# One of its reads fails, those after it work again.
private class FlakyIO < IO
  getter reads = 0

  def initialize(bytes : Bytes, @fail_at : Int32)
    @io = IO::Memory.new(bytes, writable: false)
  end

  def read(slice : Bytes) : Int32
    @reads += 1
    raise IO::Error.new("connection lost") if @reads == @fail_at
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("read-only")
  end

  delegate seek, pos, size, to: @io
end

# Goes on after errors. Returns the number of rows, or `nil` if the stream did not end well.
private def rows_with_retries(stream : Arrow::BatchStream) : Int32?
  rows = 0
  5.times do
    while batch = stream.next_batch
      rows += batch.row_count
      batch.release
    end
    return rows
  rescue IO::Error | Arrow::Error
  end
  nil
ensure
  stream.close
end

describe "Parquet streams that failed" do
  it "do not go on with later rows" do
    with_checked_pool do |pool|
      source = batches(pool)
      io = IO::Memory.new
      PQ::Writer.write_batches(source, source[0].schema, io, pool, PQ::WriterOptions.new(row_group_size: 40))
      source.each(&.release)
      format = PQ::Format.new(pool: pool)
      flaky = FlakyIO.new(io.to_slice, -1)
      rows_with_retries(format.open_stream(flaky)).should eq(120)
      flaky.reads.should be > 5
      (1..flaky.reads).each do |call|
        stream = begin
          format.open_stream(FlakyIO.new(io.to_slice, call))
        rescue IO::Error | Arrow::Error
          next
        end
        rows_with_retries(stream).should be_nil
      end
    end
  end
end
