require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType

private def types_file : {IO::Memory, PQ::FileMetaData}
  io = IO::Memory.new(File.read(File.join(__DIR__, "fixtures", "pyarrow_types.parquet")).to_slice)
  {io, PQ::Reader.read_metadata(io)}
end

private def batch(columns : Hash(String, Arrow::ColumnArray)) : Arrow::RecordBatch
  Arrow::RecordBatch.new(Arrow::Schema.new(columns.map { |name, column| Arrow::Field.new(name, column.data_type) }), columns.values)
end

private def typed(array : Arrow::PrimitiveArray(N), type : T) : Arrow::PrimitiveArray(N) forall N
  typed = Arrow::PrimitiveArray(N).new(array.values.retain, array.length, array.validity.try(&.retain), type)
  array.release
  typed
end

private def write(batch : Arrow::RecordBatch, pool, options = PQ::WriterOptions.new) : IO::Memory
  io = IO::Memory.new
  PQ::Writer.write_batches([batch], batch.schema, io, pool, options)
  io
end

# Every kind of column that is stored as fixed-size values, `size` rows of it.
private def fixed_columns(size : Int32, pool, nulls = true) : Hash(String, Arrow::ColumnArray)
  random = Random.new(5)
  pick = ->(i : Int32) { nulls && i % 7 == 3 }
  {
    "time32"    => typed(Arrow::Int32Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : i * 100 }, pool: pool), T.time32),
    "time64"    => typed(Arrow::Int64Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : i.to_i64 * 100 }, pool: pool), T.time64),
    "date64"    => typed(Arrow::Int64Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : (i - 9).to_i64 * 86_400_000 }, pool: pool), T.date64),
    "float16"   => Arrow::Float16Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : Arrow::Float16.new(i - 50) }, pool: pool),
    "fixed"     => Arrow::FixedSizeBinaryArray.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : Bytes[0, i // 256, i % 256] }, 3, pool: pool),
    "random"    => Arrow::FixedSizeBinaryArray.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : random.random_bytes(16) }, 16, pool: pool),
    "decimal32" => typed(Arrow::Int32Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : i - 50 }, pool: pool), T.decimal32(9, 2)),
    "decimal64" => typed(Arrow::Int64Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : (i - 50).to_i64 * 10_i64 ** 14 }, pool: pool), T.decimal64(18, 2)),
    "narrow256" => typed(Arrow::Int256Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : Arrow::Int256.new(i - 50) }, pool: pool), T.decimal256(20, 2)),
    "wide256"   => typed(Arrow::Int256Array.from_nullable(Array.new(size) { |i| pick.call(i) ? nil : Arrow::Int256.new(i - 50) * Arrow::Int256.new(10_i128 ** 38) }, pool: pool), T.decimal256(76, 2)),
  } of String => Arrow::ColumnArray
end

describe "Parquet types" do
  it "reads the types that pyarrow writes, and writes them back" do
    with_checked_pool do |pool|
      io, meta = types_file
      binary = T.fixed_size_binary(3)
      time = Arrow::Field.new("item", T.time32)
      expected = {
        "t32"    => {T.time32, "[1000,null,86399999]"},
        "t64us"  => {T.time64(Arrow::TimeUnit::Microsecond), "[1000000,null,86399999999]"},
        "t64ns"  => {T.time64, "[1000000000,null,86399999999000]"},
        "d64"    => {T.date64, "[-86400000,null,1767225600000]"},
        "f16"    => {T.float16, "[1.5,null,-0.25]"},
        "fsb"    => {binary, %(["616263",null,"00ff01"])},
        "uuid"   => {T.fixed_size_binary(16), %(["000102030405060708090a0b0c0d0e0f",null,"00000000000000000000000000000000"])},
        "d32"    => {T.decimal32(9, 2), "[123456789,null,-1]"},
        "d64_18" => {T.decimal64(18, 3), "[123456789012345678,null,-1]"},
        "d256"   => {T.decimal256(76, 2), %(["#{"9" * 76}",null,"-1"])},
        "d256_9" => {T.decimal256(9, 2), %(["125",null,"-1"])},
        "fsl"    => {T.fixed_size_list(Arrow::Field.new("item", T.int32, nullable: false), 2), "[[1,2],null,[3,4]]"},
        "lv"     => {T.list_view(Arrow::Field.new("item", T.fixed_size_binary(2))), %([["6162",null],null,[]])},
        "ll"     => {T.list(time), "[[1000],null,[]]"},
        "dict"   => {T.utf8_view, %(["x",null,"y"])},
        "dictb"  => {T.binary_view, %(["78",null,"78"])},
        "st"     => {T.struct_type([Arrow::Field.new("a", T.float16, nullable: false), Arrow::Field.new("b", T.fixed_size_binary(1), metadata: {"k" => "v"})]), %([{"a":1.0,"b":null},null,{"a":2.0,"b":"7a"}])},
      }
      2.times do
        meta.schema.column_names.should eq(expected.keys)
        batches = PQ::Reader.read_all(io, pool: pool)
        expected.each_with_index do |(name, (type, shown)), i|
          {name, meta.schema.fields[i].data_type}.should eq({name, type})
          meta.schema.fields[i].metadata.not_nil!["about"].should eq(name)
          Rendered.rows(batches, i).should eq(shown)
        end
        io = IO::Memory.new
        PQ::Writer.write_batches(batches, meta.schema, io, pool)
        batches.each(&.release)
        meta = PQ::Reader.read_metadata(io)
      end
      uuid = meta.schema.fields[6]
      uuid.metadata.not_nil!["ARROW:extension:name"].should eq("arrow.uuid")
      meta.tree.leaves[6].element.logical_type_name.should eq("UUID")
    end
  end

  it "keeps dictionaries when asked to" do
    with_checked_pool do |pool|
      io, meta = types_file
      meta.keep_dictionaries = true
      batches = PQ::Reader.read_all(io, pool: pool, metadata: meta, paths: ["dict", "dictb"])
      batches[0].columns.each(&.should(be_a(Arrow::DictionaryArray)))
      Rendered.rows(batches, 0).should eq(%(["x",null,"y"]))
      Rendered.rows(batches, 1).should eq(%(["78",null,"78"]))
      # Readers refuse files in which columns of different types share a dictionary ID.
      again = PQ::Reader.read_metadata(write(batches[0], pool))
      stored = PQ::ArrowSchema.decode(again.key_value_metadata[PQ::ArrowSchema::KEY]).not_nil!
      stored.fields.map(&.dictionary_id).should eq([0, 1])
      again.keep_dictionaries = true
      again.schema.fields.map(&.data_type).should eq(batches[0].schema.fields.map(&.data_type))
      batches.each(&.release)
    end
  end

  it "still reads values as the types that earlier versions gave them" do
    with_checked_pool do |pool|
      io, meta = types_file
      {
        "t32" => {T.int32, "[1000,null,86399999]"}, "t64us" => {T.int64, "[1000000,null,86399999999]"},
        "f16" => {T.float32, "[1.5,null,-0.25]"}, "fsb" => {T.binary_view, %(["616263",null,"00ff01"])},
      }.each do |name, (type, shown)|
        column_index = meta.schema.column_names.index!(name)
        column = PQ::Reader.read_column(io, meta.row_groups[0], meta.tree.fields[column_index], pool, data_type: type)
        {name, column.data_type}.should eq({name, type})
        Rendered.column(column).should eq(shown)
        column.release
      end
    end
  end

  it "round-trips, selects and prunes every type" do
    with_checked_pool do |pool|
      {true, false}.each do |nulls|
        source = batch(fixed_columns(600, pool, nulls))
        [
          PQ::WriterOptions.new(page_rows: 50, bloom_filter_columns: source.schema.column_names),
          PQ::WriterOptions.new(page_rows: 50, data_page_version: 2, use_dictionary: false),
          PQ::WriterOptions.new(page_rows: 70, store_arrow_schema: false, compression: PQ::Compression::Zstd),
        ].each do |options|
          io = write(source, pool, options)
          meta = PQ::Reader.read_metadata(io)
          read = PQ::Reader.read_all(io, pool: pool)[0]
          selection = Slice.new(40) { |i| (i * 13 + 2).to_u32 }
          source.columns.each_with_index do |column, i|
            name = source.schema.fields[i].name
            next if name == "date64" && !options.store_arrow_schema? # reads as a Date32
            # Without the Arrow schema, narrow decimals have other types, which are shown otherwise.
            Rendered.column(read.columns[i]).delete('"').should eq(Rendered.column(column).delete('"'))
            read.columns[i].data_type.should eq(column.data_type) if options.store_arrow_schema?
            read.columns[i].validate!(values: true)
            picked = PQ::Reader.read_column(io, meta.row_groups[0], meta.tree.fields[i], pool, selection: selection)
            rows = JSON.parse(Rendered.column(column))
            Rendered.column(picked).delete('"').should eq(selection.map { |row| rows[row.to_i] }.to_a.to_json.delete('"'))
            picked.release
            chunk = meta.row_groups[0].columns[i]
            chunk.statistics.not_nil!.null_count.should eq(nulls ? 86 : 0)
            chunk.statistics.not_nil!.min_value.should_not be_nil, name
          end
          read.release
        end
        source.release
      end
    end
  end

  it "writes Float16, Date64, seconds and decimals of any width as Parquet has them" do
    with_checked_pool do |pool|
      source = batch({
        "s"     => typed(Arrow::Int32Array.from_values([1, 86_399], pool: pool), T.time32(Arrow::TimeUnit::Second)),
        "f"     => Arrow::Float16Array.from_values([Arrow::Float16.new(-0.0), Arrow::Float16.new(Float32::NAN)], pool: pool),
        "d"     => typed(Arrow::Int64Array.from_values([-86_400_000_i64, 0_i64], pool: pool), T.date64),
        "small" => typed(Arrow::Int256Array.from_values([Arrow::Int256.new(5), Arrow::Int256.new(-5)], pool: pool), T.decimal256(9, 0)),
      } of String => Arrow::ColumnArray)
      io = write(source, pool)
      source.release
      meta = PQ::Reader.read_metadata(io)
      meta.schema.fields.map(&.data_type).should eq([T.time32, T.float16, T.date64, T.decimal256(9, 0)])
      meta.tree.leaves.map { |leaf| {leaf.element.physical_type, leaf.element.type_length} }.should eq([
        {PQ::PhysicalType::Int32, nil}, {PQ::PhysicalType::FixedLenByteArray, 2}, {PQ::PhysicalType::Int32, nil}, {PQ::PhysicalType::Int32, nil},
      ])
      batches = PQ::Reader.read_all(io, pool: pool)
      (0..3).map { |i| Rendered.rows(batches, i) }.should eq([%([1000,86399000]), %([-0.0,"NaN"]), "[-86400000,0]", %(["5","-5"])])
      batches.each(&.release)
      # Like for other floats, there are no bounds with a NaN, and zeros have both signs.
      stats = meta.row_groups[0].columns[1].statistics.not_nil!
      {stats.min_value, stats.max_value, stats.nan_count}.should eq({nil, nil, 1})
      source = batch({"f" => Arrow::Float16Array.from_values([Arrow::Float16.new(-0.0), Arrow::Float16.new(-2)], pool: pool)} of String => Arrow::ColumnArray)
      stats = PQ::Reader.read_metadata(write(source, pool)).row_groups[0].columns[0].statistics.not_nil!
      {stats.min_value, stats.max_value}.should eq({Bytes[0, 0xC0], Bytes[0, 0]})
      source.release
    end
  end

  it "names the writer in the form that parquet-mr understands" do
    with_checked_pool do |pool|
      source = batch({"id" => Arrow::Int32Array.from_values([1, 2], pool: pool).as(Arrow::ColumnArray)})
      io = write(source, pool)
      source.release
      # See org.apache.parquet.VersionParser.
      PQ::Reader.read_metadata(io).created_by.should match(/\Aarrow-parquet version \d+\.\d+\.\d+\z/)
    end
  end

  it "writes no Bloom filter for booleans, which parquet-mr could not read" do
    with_checked_pool do |pool|
      source = batch({
        "flag" => Arrow::BooleanArray.from_values([true, false], pool: pool).as(Arrow::ColumnArray),
        "id"   => Arrow::Int32Array.from_values([1, 2], pool: pool).as(Arrow::ColumnArray),
      })
      io = write(source, pool, PQ::WriterOptions.new(bloom_filter_columns: ["flag", "id"]))
      source.release
      PQ::Reader.read_metadata(io).row_groups[0].columns.map(&.bloom_filter_offset.nil?).should eq([true, false])
    end
  end

  it "expands run-end encoded columns, and refuses unions and values that do not fit" do
    with_checked_pool do |pool|
      runs = Arrow::RunEndEncodedArray.new(
        Arrow::Int32Array.from_values([2, 5, 6], pool: pool), Arrow::Utf8ViewArray.from_nullable(["a", nil, "b"], pool: pool), 6)
      source = batch({"r" => runs.slice(1, 5).as(Arrow::ColumnArray)})
      runs.release
      io = write(source, pool)
      source.release
      PQ::Reader.read_metadata(io).schema.fields[0].data_type.should eq(T.utf8_view)
      batches = PQ::Reader.read_all(io, pool: pool)
      Rendered.rows(batches, 0).should eq(%(["a",null,null,null,"b"]))
      batches.each(&.release)

      union = T.union([Arrow::Field.new("a", T.int64)], Arrow::UnionMode::Sparse)
      [union, T.list(union), T.fixed_size_binary(0)].each do |type|
        expect_raises(Arrow::UnsupportedError, /Union|FixedSizeBinary/) do
          PQ::Writer.write_batches([] of Arrow::RecordBatch, Arrow::Schema.new([Arrow::Field.new("u", type)]), IO::Memory.new, pool)
        end
      end
      {
        "no whole day" => typed(Arrow::Int64Array.from_values([5_i64], pool: pool), T.date64),
        "does not fit" => typed(Arrow::Int256Array.from_values([Arrow::Int256.new(10_i64 ** 10)], pool: pool), T.decimal256(9, 0)),
      }.each do |message, column|
        source = batch({"x" => column.as(Arrow::ColumnArray)})
        expect_raises(Arrow::Error, message) { write(source, pool) }
        source.release
      end
    end
  end
end
