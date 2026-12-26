require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType

# Counts what it is asked for, like a file behind a network.
private class CountingIO < IO
  getter reads = 0
  getter bytes = 0_i64

  def initialize(@bytes_of_file : Bytes)
    @io = IO::Memory.new(@bytes_of_file, writable: false)
  end

  def read(slice : Bytes) : Int32
    @reads += 1
    @bytes += slice.size
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("read-only")
  end

  def seek(offset : Int, whence : IO::Seek = IO::Seek::Set)
    @io.seek(offset, whence)
  end

  def pos
    @io.pos
  end

  def reset : self
    @reads = 0
    @bytes = 0
    self
  end
end

private def file(pool, rows : Int32, options : PQ::WriterOptions) : Bytes
  text = Array.new(rows) { |i| i % 5 == 0 ? nil : "text #{i % 40}" }
  lists = Array.new(rows) { |i| i % 7 == 0 ? nil : Array.new(i % 4) { |k| (i + k).to_i64 } }
  batch = Arrow::RecordBatch.new(
    Arrow::Schema.new([
      Arrow::Field.new("id", T.int64, nullable: false), Arrow::Field.new("t", T.utf8_view), Arrow::Field.new("l", T.list(T.int64)),
      Arrow::Field.new("s", T.struct_type([Arrow::Field.new("t", T.utf8_view), Arrow::Field.new("l", T.list(T.int64))])),
    ]),
    begin
      strings, nested = Arrow::Utf8ViewArray.from_nullable(text, pool: pool), Arrow::ListArray.from_int64_lists(lists, pool: pool)
      [Arrow::Int64Array.from_values(Array.new(rows, &.to_i64), pool: pool), strings, nested,
       Arrow::StructArray.new(["t", "l"], [strings.retain, nested.retain] of Arrow::ColumnArray, rows)] of Arrow::ColumnArray
    end)
  io = IO::Memory.new
  PQ::Writer.write_batches([batch], batch.schema, io, pool, options)
  batch.release
  io.to_slice
end

describe "Reading selected rows" do
  it "returns what the whole column has at these rows" do
    random = Random.new(5)
    with_checked_pool do |pool|
      { {false, 1}, {true, 1}, {true, 2} }.each do |dictionary, version|
        bytes = file(pool, 1000, PQ::WriterOptions.new(page_rows: 37, page_size: 700, use_dictionary: dictionary, data_page_version: version))
        io = CountingIO.new(bytes)
        meta = PQ::Reader.read_metadata(io)
        4.times do |column|
          node = meta.tree.fields[column]
          whole = PQ::Reader.read_column(io, meta.row_groups[0], node, pool)
          expected = JSON.parse(Rendered.column(whole)).as_a
          whole.release
          25.times do |round|
            share = {0.001, 0.02, 0.3, 0.6}.sample(random)
            from = random.rand(900)
            selection = (0...1000).select { |i| round.odd? ? random.rand < share : from <= i < from + 90 }
            rows = Slice.new(selection.size) { |i| selection[i].to_u32 }
            some = PQ::Reader.read_column(io, meta.row_groups[0], node, pool, selection: rows)
            JSON.parse(Rendered.column(some)).as_a.should eq(selection.map { |i| expected[i] })
            some.release
          end
        end
      end
    end
  end

  it "reads pages that are next to each other at once, and no others" do
    with_checked_pool do |pool|
      bytes = file(pool, 20_000, PQ::WriterOptions.new(page_rows: 500, compression: PQ::Compression::Uncompressed, data_page_version: 2))
      io = CountingIO.new(bytes)
      meta = PQ::Reader.read_metadata(io)
      group = meta.row_groups[0]
      rows = Slice.new(5_000) { |i| (10_000 + i).to_u32 }
      3.times do |column|
        size = group.columns[column].total_compressed_size
        PQ::Reader.read_column(io.reset, group, meta.tree.fields[column], pool, selection: rows).release
        # The index, and ten pages out of forty.
        io.reads.should be <= 3
        io.bytes.should be < size * 0.3
      end

      # Two places that are far from each other.
      far = Slice[3_u32, 19_999_u32]
      PQ::Reader.read_column(io.reset, group, meta.tree.fields[0], pool, selection: far).release
      io.reads.should be <= 4
      io.bytes.should be < 500 * 8 * 2 + 4096
    end
  end

  it "does not trust an index that does not fit the pages" do
    with_checked_pool do |pool|
      bytes = file(pool, 1000, PQ::WriterOptions.new(page_rows: 100))
      meta = PQ::Reader.read_metadata(IO::Memory.new(bytes))
      group = meta.row_groups[0]
      list = group.columns[2]
      rows = Slice[950_u32]
      # That of another column has pages of the same rows, but at other positions.
      list.offset_index_offset, list.offset_index_length = group.columns[3].offset_index_offset, group.columns[3].offset_index_length
      group.columns[2] = list
      expect_raises(Arrow::Error) { PQ::Reader.read_column(IO::Memory.new(bytes), group, meta.tree.fields[2], pool, selection: rows) }
      group.num_rows = 900_i64
      expect_raises(Arrow::Error) { PQ::Reader.read_column(IO::Memory.new(bytes), group, meta.tree.fields[2], pool, selection: rows) }
    end
  end

  it "skips pages of nested columns whose leaves have different pages" do
    with_checked_pool do |pool|
      { {1, true}, {2, false} }.each do |version, dictionary|
        bytes = file(pool, 20_000, PQ::WriterOptions.new(
          page_size: 3_000, compression: PQ::Compression::Uncompressed, data_page_version: version, use_dictionary: dictionary))
        io = CountingIO.new(bytes)
        meta = PQ::Reader.read_metadata(io)
        group, node = meta.row_groups[0], meta.tree.fields[3]
        pages = {3, 4}.map { |leaf| PQ::Reader.read_offset_index(io, group.columns[leaf]).not_nil!.page_locations.map(&.first_row_index) }
        pages[0].should_not eq(pages[1])
        whole = PQ::Reader.read_column(io, group, node, pool)
        expected = JSON.parse(Rendered.column(whole)).as_a
        whole.release
        [[7], [0, 9_999, 19_999], (12_000...12_900).to_a].each do |wanted|
          rows = Slice.new(wanted.size) { |i| wanted[i].to_u32 }
          some = PQ::Reader.read_column(io.reset, group, node, pool, selection: rows)
          JSON.parse(Rendered.column(some)).as_a.should eq(wanted.map { |i| expected[i] })
          some.release
          io.bytes.should be < (group.columns[3].total_compressed_size + group.columns[4].total_compressed_size) * 0.4
        end
        PQ::Reader.read_column(io.reset, group, node, pool, selection: Slice(UInt32).empty).tap(&.length.should(eq(0))).release
        io.bytes.should be < 8_192
      end
    end
  end

  it "rejects rows of nested columns that are not in the row group" do
    with_checked_pool do |pool|
      bytes = file(pool, 1_000, PQ::WriterOptions.new(page_rows: 100))
      io = IO::Memory.new(bytes)
      meta = PQ::Reader.read_metadata(io)
      [2, 3].each do |column|
        expect_raises(Arrow::IndexOutOfBoundsError) do
          PQ::Reader.read_column(io, meta.row_groups[0], meta.tree.fields[column], pool, selection: Slice[5_u32, 1_000_u32]).release
        end
      end
    end
  end
end
