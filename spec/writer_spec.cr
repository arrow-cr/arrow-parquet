require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType

private def write(columns : Hash(String, Arrow::ColumnArray), pool, options = PQ::WriterOptions.new, copies = 1, metadata = nil) : IO::Memory
  schema = Arrow::Schema.new(columns.map { |name, column| Arrow::Field.new(name, column.data_type) }, metadata)
  batch = Arrow::RecordBatch.new(schema, columns.values)
  io = IO::Memory.new
  PQ::Writer.write_batches([batch] * copies, schema, io, pool, options)
  batch.release
  io
end

private def ints(values : Array(Int64?), type : T, pool) : Arrow::Int64Array
  plain = Arrow::Int64Array.from_nullable(values, pool: pool)
  typed = Arrow::Int64Array.new(plain.values.retain, values.size, plain.validity.try(&.retain), type)
  plain.release
  typed
end

private def read(io : IO, pool, & : Array(Arrow::RecordBatch) ->) : Nil
  batches = PQ::Reader.read_all(io, pool: pool)
  yield batches
  batches.each(&.release)
end

private def file_with(chunk : PQ::ColumnChunkMeta, pages : Bytes, name : String, physical : PQ::PhysicalType, rows : Int64) : IO::Memory
  io = IO::Memory.new
  io.write("PAR1".to_slice)
  io.write(pages)
  elements = [
    PQ::SchemaElement.new(name: "schema", num_children: 1),
    PQ::SchemaElement.new(name: name, physical_type: physical, repetition: PQ::Repetition::Optional),
  ]
  meta = PQ::FileMetaData.new(elements, rows, [PQ::RowGroupMeta.new([chunk], pages.size.to_i64, rows)])
  footer = IO::Memory.new
  meta.write_thrift(PQ::Thrift::Writer.new(footer))
  io.write(footer.to_slice)
  io.write_bytes(footer.bytesize, IO::ByteFormat::LittleEndian)
  io.write("PAR1".to_slice)
  io.rewind
end

private def one_page(header : PQ::PageHeader, body : Bytes, encoding : PQ::Encoding, physical : PQ::PhysicalType, rows : Int64) : IO::Memory
  pages = IO::Memory.new
  header.write_thrift(PQ::Thrift::Writer.new(pages))
  pages.write(body)
  chunk = PQ::ColumnChunkMeta.new(
    physical_type: physical, encodings: [encoding], path_in_schema: ["x"], codec: PQ::Compression::Uncompressed, num_values: rows,
    total_uncompressed_size: pages.bytesize.to_i64, total_compressed_size: pages.bytesize.to_i64, data_page_offset: 4_i64,
  )
  file_with(chunk, pages.to_slice, "x", physical, rows)
end

describe Arrow::Parquet::Writer do
  it "round-trips every encoding with every codec, in pages of any size" do
    random = Random.new(3)
    with_checked_pool do |pool|
      numbers = Array(Int64?).new(700) { |i| i % 11 == 0 ? nil : 1_700_000_000_000 + i * 1000 + random.rand(100) }
      texts = Array(String?).new(700) { |i| i % 13 == 5 ? nil : "https://example.com/#{i // 10}/#{random.rand(1000)}" }
      flags = Array(Bool?).new(700) { |i| i % 7 == 0 ? nil : i % 100 < 50 }
      encodings = [
        {PQ::Encoding::DeltaBinaryPacked, PQ::Encoding::DeltaByteArray, PQ::Encoding::Rle},
        {PQ::Encoding::ByteStreamSplit, PQ::Encoding::DeltaLengthByteArray, PQ::Encoding::Rle},
        {PQ::Encoding::Plain, PQ::Encoding::Plain, PQ::Encoding::Plain},
      ]
      codecs = PQ::Compression.values.reject(&.lzo?)
      codecs.each_with_index do |codec, i|
        encodings.each do |number, text, flag|
          columns = {
            "n" => Arrow::Int64Array.from_nullable(numbers, pool: pool),
            "t" => Arrow::Utf8ViewArray.from_nullable(texts, pool: pool),
            "b" => Arrow::BooleanArray.from_nullable(flags, pool: pool),
          } of String => Arrow::ColumnArray
          io = write(columns, pool, PQ::WriterOptions.new(
            compression: codec, page_rows: 100 + i, data_page_version: 1 + i % 2, row_group_size: 500,
            column_encodings: {"n" => number, "t" => text, "b" => flag},
          ), copies: 2)
          meta = PQ::Reader.read_metadata(io)
          meta.row_groups[0].columns.map(&.encodings.includes?(number))[0].should be_true
          meta.row_groups[0].columns.all?(&.codec.==(codec)).should be_true
          PQ::Reader.read_offset_index(io, meta.row_groups[0].columns[1]).not_nil!.page_locations.size.should be >= 4
          read(io, pool) do |batches|
            batches.map(&.row_count).should eq([500, 500, 400])
            Rendered.rows(batches, 0).should eq((numbers * 2).to_json)
            Rendered.rows(batches, 1).should eq((texts * 2).to_json)
            Rendered.rows(batches, 2).should eq((flags * 2).to_json)
          end
        end
      end
    end
  end

  it "adds checksums, which the reader verifies" do
    with_checked_pool do |pool|
      {true, false}.each do |checksums|
        values = Array.new(1_000, &.to_i64)
        io = write({"n" => Arrow::Int64Array.from_values(values, pool: pool)} of String => Arrow::ColumnArray, pool,
          PQ::WriterOptions.new(compression: PQ::Compression::Uncompressed, write_page_checksums: checksums))
        chunk = PQ::Reader.read_metadata(io).row_groups[0].columns[0]
        io.to_slice[chunk.data_page_offset + chunk.total_compressed_size - 5] ^= 1
        if checksums
          expect_raises(Arrow::Error, "checksum") { PQ::Reader.read_all(io, pool: pool) }
        else
          PQ::Reader.read_all(io, pool: pool).each(&.release)
        end
      end
    end
  end

  it "keeps metadata, field IDs, sort order, time zones and units" do
    with_checked_pool do |pool|
      columns = {
        "at"      => ints([1_i64, nil, -5_i64], T.timestamp(Arrow::TimeUnit::Microsecond, "Asia/Tokyo"), pool),
        "seconds" => ints([1_i64, nil, -5_i64], T.timestamp(Arrow::TimeUnit::Second, "UTC"), pool),
        "took"    => ints([1_i64, nil, -5_i64], T.duration(Arrow::TimeUnit::Nanosecond), pool),
      } of String => Arrow::ColumnArray
      io = write(columns, pool, PQ::WriterOptions.new(
        key_value_metadata: {"a" => "1"}, field_ids: {"at" => 4, "took" => 9},
        sorting_columns: [PQ::WriterOptions::SortColumn.new("took", descending: true)],
      ), metadata: {"b" => "2"})
      meta = PQ::Reader.read_metadata(io)
      meta.key_value_metadata.reject(PQ::ArrowSchema::KEY).should eq({"a" => "1", "b" => "2"})
      meta.tree.fields.map(&.field_id).should eq([4, nil, 9])
      sorting = meta.row_groups[0].sorting_columns.not_nil!
      sorting.map { |column| {column.column_index, column.descending, column.nulls_first} }.should eq([{2, true, false}])
      schema = meta.to_arrow_schema
      schema.metadata.should eq({"a" => "1", "b" => "2"})
      schema.fields.map(&.data_type).should eq([
        T.timestamp(Arrow::TimeUnit::Microsecond, "Asia/Tokyo"), T.timestamp(Arrow::TimeUnit::Millisecond, "UTC"), T.duration(Arrow::TimeUnit::Nanosecond),
      ])
      read(io, pool) do |batches|
        Rendered.rows(batches, 0).should eq("[1,null,-5]")
        Rendered.rows(batches, 1).should eq("[1000,null,-5000]")
        Rendered.rows(batches, 2).should eq("[1,null,-5]")
      end
      expect_raises(Arrow::Error, "does not fit") do
        column = ints([Int64::MAX] of Int64?, T.timestamp(Arrow::TimeUnit::Second), pool)
        batch = Arrow::RecordBatch.new(Arrow::Schema.new([Arrow::Field.new("s", column.data_type)]), [column] of Arrow::ColumnArray)
        begin
          PQ::Writer.write_batches([batch], batch.schema, IO::Memory.new, pool)
        ensure
          batch.release
        end
      end
    end
  end

  it "writes batches as they come" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("n", T.int64)])
      io = IO::Memory.new
      kept = nil
      meta = PQ::Writer.open(io, schema, pool, PQ::WriterOptions.new(row_group_size: 100)) do |writer|
        kept = writer
        5.times do |i|
          batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values(Array.new(30) { |k| (i * 30 + k).to_i64 }, pool: pool)] of Arrow::ColumnArray)
          writer.write(batch)
          batch.release
        end
        writer.flush
        writer.row_count.should eq(150)
        writer.bytes_written.should eq(io.bytesize)
      end
      meta.row_groups.map(&.num_rows).should eq([100, 50])
      read(io, pool) { |batches| Rendered.rows(batches, 0).should eq((0...150).to_a.to_json) }
      expect_raises(Arrow::Error, "closed") { kept.not_nil!.close }

      # A failure must not leave a file that looks complete, nor its rows in memory.
      failed = IO::Memory.new
      expect_raises(Exception, "stop") do
        PQ::Writer.open(failed, schema, pool) do |writer|
          batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
          writer.write(batch)
          batch.release
          raise "stop"
        end
      end
      expect_raises(Arrow::Error) { PQ::Reader.read_metadata(failed) }
    end
  end

  it "cannot finish a file after some of its rows could not be written" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("s", T.timestamp(Arrow::TimeUnit::Second))])
      io = IO::Memory.new
      writer = PQ::Writer.new(io, schema, pool, PQ::WriterOptions.new(row_group_size: 2))
      [[1_i64, 2_i64], [3_i64, Int64::MAX]].each_with_index do |values, i|
        batch = Arrow::RecordBatch.new(schema, [ints(values.map(&.as(Int64?)), schema[0].data_type, pool)] of Arrow::ColumnArray)
        begin
          i == 0 ? writer.write(batch) : expect_raises(Arrow::Error, "does not fit") { writer.write(batch) }
        ensure
          batch.release
        end
      end
      # The footer would count rows that are not there.
      expect_raises(Arrow::Error, "closed") { writer.close }
      expect_raises(Arrow::Error) { PQ::Reader.read_metadata(io) }
    end
  end

  it "refuses encodings, sort columns and field IDs that do not fit the schema" do
    schema = Arrow::Schema.new([Arrow::Field.new("n", T.int64)])
    {
      PQ::WriterOptions.new(column_encodings: {"n" => PQ::Encoding::DeltaByteArray}),
      PQ::WriterOptions.new(column_encodings: {"m" => PQ::Encoding::Plain}),
      PQ::WriterOptions.new(sorting_columns: [PQ::WriterOptions::SortColumn.new("m")]),
      PQ::WriterOptions.new(field_ids: {"m" => 1}),
    }.each do |options|
      expect_raises(Arrow::Error) { PQ::Writer.open(IO::Memory.new, schema, options: options) { } }
    end
  end
end

describe Arrow::Parquet::Reader do
  it "converts INT96 timestamps, and says when they do not fit" do
    with_checked_pool do |pool|
      io = IO::Memory.new(File.read("#{__DIR__}/fixtures/testing_int96_from_spark.parquet"))
      expect_raises(Arrow::Error, "int96_unit") { PQ::Reader.read_all(io, pool: pool) }
      meta = PQ::Reader.read_metadata(io)
      meta.int96_unit = Arrow::TimeUnit::Microsecond
      meta.to_arrow_schema[0].data_type.time_unit.should eq(Arrow::TimeUnit::Microsecond)
      batch = PQ::Reader.read_row_group(io, meta, 0, nil, pool)
      column = batch.columns[0].as(Arrow::Int64Array)
      Array.new(6) { |i| column.null?(i) ? nil : column.raw_value(i) }.should eq(
        [1704141296123456, 1704070800000000, 253402225200000000, 1735599600000000, nil, 9089380393200000000])
      batch.release
      # The bounds of these columns were never ordered.
      PQ::RowGroupPruner.can_prune?(meta.row_groups[0], meta.to_arrow_schema, [Arrow::Predicate.gt("a", Int64::MAX - 1)]).should be_false
    end
  end

  it "reads pages with the deprecated bit-packed levels" do
    with_checked_pool do |pool|
      # Levels 1 0 1 1 0, highest bit first, and three values.
      body = IO::Memory.new
      body.write_byte(0b1011_0000_u8)
      {7, 8, 9}.each { |value| body.write_bytes(value.to_i64, IO::ByteFormat::LittleEndian) }
      header = PQ::PageHeader.new(body.bytesize, body.bytesize, 5, def_level_encoding: PQ::Encoding::BitPacked, rep_level_encoding: PQ::Encoding::BitPacked)
      io = one_page(header, body.to_slice, PQ::Encoding::Plain, PQ::PhysicalType::Int64, 5_i64)
      read(io, pool) { |batches| Rendered.rows(batches, 0).should eq("[7,null,8,9,null]") }
    end
  end

  it "charges the pool for the elements of null lists of a claimed size" do
    with_checked_pool do |pool|
      offsets = Arrow::AlignedBuffer.allocate(16_i64, pool: pool, zero: true)
      bits = Arrow::ValidityBitmapBuilder.new(3, pool: pool)
      3.times { bits.append(false) }
      list = Arrow::ListArray.new(offsets, Arrow::Int32Array.from_values([] of Int32, pool: pool), 3, bits.finish, 0, T.list(T.int32))
      io = write({"x" => list} of String => Arrow::ColumnArray, pool)
      claimed = Arrow::Schema.new([Arrow::Field.new("x", T.fixed_size_list(T.int32, 600_000_000))])
      known = PQ::Reader.read_metadata(io)
      stored = {PQ::ArrowSchema::KEY => PQ::ArrowSchema.encode(claimed)}
      meta = PQ::FileMetaData.new(known.schema_elements, known.num_rows, known.row_groups, key_value_metadata: stored)
      meta.to_arrow_schema[0].data_type.fixed_list_size.should eq(600_000_000)
      with_checked_pool(limit_bytes: 16_i64 * 1024 * 1024) do |small|
        before = GC.stats.total_bytes
        expect_raises(Arrow::Error) { PQ::Reader.read_all(io, metadata: meta, pool: small) }
        (GC.stats.total_bytes - before).should be < 1024 * 1024
      end
    end
  end

  it "charges the pool for all that a small page claims to have" do
    count = 1_500_000_000
    body = IO::Memory.new
    # One run of levels, then one of the only value.
    levels = IO::Memory.new
    PQ::Thrift::Writer.new(levels).write_varint(count.to_u64 << 1)
    levels.write_byte(1_u8)
    body.write_bytes(levels.bytesize, IO::ByteFormat::LittleEndian)
    body.write(levels.to_slice)
    runs = IO::Memory.new
    PQ::Thrift::Writer.new(runs).write_varint(count.to_u64 << 1)
    runs.write_byte(1_u8)
    body.write_bytes(runs.bytesize, IO::ByteFormat::LittleEndian)
    body.write(runs.to_slice)
    header = PQ::PageHeader.new(body.bytesize, body.bytesize, count, encoding: PQ::Encoding::Rle)
    io = one_page(header, body.to_slice, PQ::Encoding::Rle, PQ::PhysicalType::Boolean, count.to_i64)
    with_checked_pool(limit_bytes: 16_i64 * 1024 * 1024) do |pool|
      before = GC.stats.total_bytes
      expect_raises(Arrow::Error) { PQ::Reader.read_all(io, pool: pool) }
      (GC.stats.total_bytes - before).should be < 1024 * 1024
    end
  end
end

describe "Bloom filter caches" do
  it "do not mix up the filters of different files" do
    with_checked_pool do |pool|
      options = PQ::WriterOptions.new(compression: :uncompressed, bloom_filter_columns: ["id"])
      files = {[1_i64, 9_i64], [5_i64, 6_i64]}.map do |values|
        write({"id" => Arrow::Int64Array.from_values(values, pool: pool)} of String => Arrow::ColumnArray, pool, options)
      end
      predicates = [PQ::RowGroupPredicate.eq("id", 5_i64)]

      # Nothing says which file an `IO` is, unless there is a `cache_key`.
      cache = PQ::BloomFilterCache.new
      counts = files.map do |io|
        batches = PQ::Reader.read_all(io, pool: pool, predicates: predicates, bloom_cache: cache)
        batches.each(&.release)
        batches.size
      end
      counts.should eq({0, 1})

      # A file may be replaced by another one.
      [ObjectStore::MemoryObjectStore.new, UntaggedStore.new].each do |store|
        cache = PQ::BloomFilterCache.new
        counts = files.map do |io|
          store.put("a.parquet", io.to_slice)
          batches = PQ::Reader.read_all(store, "a.parquet", pool: pool, predicates: predicates, bloom_cache: cache)
          batches.each(&.release)
          batches.size
        end
        counts.should eq({0, 1})
      end
    end
  end
end

# A store that cannot tell versions of files apart.
private class UntaggedStore
  include ObjectStore

  @files = {} of String => Bytes

  def get(path : String) : Bytes
    @files[path]
  end

  def put(path : String, data : Bytes) : Nil
    @files[path] = data.dup
  end

  def list(prefix : String = "") : Array(String)
    @files.keys.select(&.starts_with?(prefix)).sort!
  end

  def exists?(path : String) : Bool
    @files.has_key?(path)
  end

  def delete(path : String) : Nil
    @files.delete(path)
  end
end
