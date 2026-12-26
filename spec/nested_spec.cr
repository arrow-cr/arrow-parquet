require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType

private def fixture(name : String, pool, & : IO::Memory, PQ::FileMetaData ->) : Nil
  io = IO::Memory.new(File.read(File.join(__DIR__, "fixtures", "#{name}.parquet")).to_slice)
  yield io, PQ::Reader.read_metadata(io)
end

private def read(io, pool, paths : Array(String)? = nil) : {Array(String), Arrow::Schema}
  batches = PQ::Reader.read_all(io, pool: pool, paths: paths)
  shown = Array.new(batches[0].column_count) { |c| Rendered.rows(batches, c) }
  schema = batches[0].schema
  batches.each(&.release)
  {shown, schema}
end

private def validity(random, size, share, pool) : Arrow::ValidityBitmap?
  return nil if share == 0
  builder = Arrow::ValidityBitmapBuilder.new(size, pool: pool)
  size.times { builder.append(random.rand >= share) }
  builder.finish
end

private def offsets(random, size, pool) : {Arrow::AlignedBuffer, Int32}
  buffer = Arrow::AlignedBuffer.allocate((size.to_i64 + 1) * 4, pool: pool, zero: true)
  total = 0
  size.times { |i| buffer.as_ptr(Int32)[i + 1] = (total += random.rand(4)) }
  {buffer, total}
end

private def random_array(random : Random, type : T, size : Int32, nulls : Float64, pool) : Arrow::ColumnArray
  case type.kind
  when .list?
    starts, total = offsets(random, size, pool)
    Arrow::ListArray.new(starts, random_array(random, type.list_element_type, total, nulls, pool), size, validity(random, size, nulls, pool), 0, type)
  when .map?
    starts, total = offsets(random, size, pool)
    entries = Arrow::StructArray.new([type.map_key_name, type.map_value_name], [
      random_array(random, type.map_key_type, total, 0.0, pool), random_array(random, type.map_value_type, total, nulls, pool),
    ] of Arrow::ColumnArray, total)
    Arrow::MapArray.new(starts, entries, size, validity(random, size, nulls, pool), 0, type)
  when .struct?
    children = type.struct_fields.map { |_, child| random_array(random, child, size, nulls, pool).as(Arrow::ColumnArray) }
    Arrow::StructArray.new(type.struct_fields.map(&.[0]), children, size, validity(random, size, nulls, pool), type)
  when .utf8_view?
    Arrow::Utf8ViewArray.from_nullable(Array.new(size) { random.rand < nulls ? nil : "v" * random.rand(20) }, pool: pool)
  when .boolean?
    Arrow::BooleanArray.from_nullable(Array.new(size) { random.rand < nulls ? nil : random.next_bool }, pool: pool)
  else
    Arrow::Int64Array.from_nullable(Array.new(size) { random.rand < nulls ? nil : random.rand(50_i64) }, pool: pool)
  end
end

private def random_type(random : Random, depth : Int32) : T
  return [T.int64, T.utf8_view, T.boolean].sample(random) if depth == 0
  case random.rand(4)
  when 0, 1 then T.list(random_type(random, depth - 1))
  when 2    then T.map(T.utf8_view, random_type(random, depth - 1))
  else           T.struct_type(Array.new(1 + random.rand(3)) { |i| {"f#{i}", random_type(random, random.rand(depth))} })
  end
end

describe "Nested Parquet columns" do
  it "reads those of pyarrow with nulls at every level" do
    with_checked_pool do |pool|
      fixture("pyarrow_nested", pool) do |io, meta|
        columns, schema = read(io, pool)
        schema.metadata.should eq({"owner" => "spec"})
        columns[1].should eq(%([[{"n":1,"tags":["a","b"]},{"n":null,"tags":[]},null],[],null,[{"n":4,"tags":null},{"n":5,"tags":[null,"c"]}]]))
        columns[2].should eq(%([[["k",[1,2]],["l",null]],[],null,[["m",[]]]]))
        columns[3].should eq(%([{"p":{"x":1.5},"ok":true},{"p":null,"ok":null},null,{"p":{"x":null},"ok":false}]))
        schema[4].data_type.should eq(T.timestamp(Arrow::TimeUnit::Microsecond, "America/New_York"))
        columns[6].should eq("[1.5,null,-2.0,0.0]")
        schema[5].data_type.should eq(T.time64(Arrow::TimeUnit::Microsecond))
        schema[6].data_type.should eq(T.float16)
        # Nothing is left to say about them in metadata.
        schema[5].metadata.should be_nil
        schema[6].metadata.should be_nil
        meta.tree.fields[0].field_id.should eq(7)

        # Each leaf has statistics of its own.
        tags = meta.tree.leaves.find!(&.dotted_path.== "items.element.tags.element")
        stats = meta.row_groups[1].columns[tags.leaf_index].statistics.not_nil!
        {String.new(stats.min_value.not_nil!), String.new(stats.max_value.not_nil!)}.should eq({"c", "c"})
      end
    end
  end

  it "reads single leaves" do
    with_checked_pool do |pool|
      fixture("pyarrow_nested", pool) do |io, meta|
        columns, schema = read(io, pool, ["items.element.n", "attrs.value", "id", "pos.p"])
        schema.column_names.should eq(["id", "items", "attrs", "pos"])
        columns.should eq([
          "[1,2,3,4]",
          %([[{"n":1},{"n":null},null],[],null,[{"n":4},{"n":5}]]),
          "[[[1,2],null],[],null,[[]]]",
          %([{"p":{"x":1.5}},{"p":null},null,{"p":{"x":null}}]),
        ])
        expect_raises(Arrow::SchemaError, "nope") { meta.tree.project(["items.nope"]) }
        meta.tree.project([%w(pos ok), %w(attrs key_value key)]).to_arrow_schema.fields.map(&.data_type.to_s).should eq(
          ["List<key: Utf8View not null>", "Struct<ok: Boolean>"])
        column = PQ::Reader.read_column(io, meta.row_groups[0], meta.tree.fields[1], pool, selection: Slice[0_u32, 2_u32])
        Rendered.column(column).should eq(%([[{"n":1,"tags":["a","b"]},{"n":null,"tags":[]},null],null]))
        column.release
      end
    end
  end

  it "reads the lists and maps of older writers" do
    with_checked_pool do |pool|
      {
        # A list of two levels, whose elements are lists themselves.
        "testing_old_list_structure" => {["a"], ["[[[1,2],[3,4]]]"]},
        # A repeated group without a list around it.
        "testing_repeated_no_annotation" => {["phoneNumbers"], nil},
        "testing_map_no_value"           => {["my_map", "my_map_no_v", "my_list"], nil},
        "testing_nested_lists"           => {["a"], [%([[[["a","b"],["c"]],[null,["d"]]],[[["a","b"],["c","d"]],[null,["e"]]],[[["a","b"],["c","d"],["e"]],[null,["f"]]]])]},
        "testing_nonnullable"            => {["int_map_array"], [%([[[],[["k1",1]],[],[]]])]},
      }.each do |name, (paths, expected)|
        fixture(name, pool) do |io, _|
          columns, _ = read(io, pool, paths)
          if name == "testing_repeated_no_annotation"
            columns[0].should eq(%([null,null,{"phone":[]},{"phone":[{"number":5555555555,"kind":null}]},{"phone":[{"number":1111111111,"kind":"home"}]},{"phone":[{"number":1111111111,"kind":"home"},{"number":2222222222,"kind":null},{"number":3333333333,"kind":"mobile"}]}]))
          elsif name == "testing_map_no_value"
            columns[0].should eq("[[[1,null],[2,null],[3,null]],[[4,null],[5,null],[6,null]],[[7,null],[8,null],[9,null]]]")
            columns[1..].each(&.should(eq("[[1,2,3],[4,5,6],[7,8,9]]")))
          else
            columns.should eq(expected)
          end
        end
      end
    end
  end

  it "reads lists that earlier versions wrote as JSON" do
    with_checked_pool do |pool|
      fixture("json_lists", pool) do |io, meta|
        meta.to_arrow_schema.fields.map(&.data_type).should eq([T.utf8_view, T.utf8_view])
        { {T.float64, "[[1.5,-2.0],null,[]]"}, {T.uint64, "[[1,18446744073709551615],[7],null]"} }.each_with_index do |(type, expected), i|
          column = PQ::Reader.read_column_chunk(io, meta.row_groups[0].columns[i], Arrow::Field.new("x", T.list(type)), pool)
          Rendered.column(column).should eq(expected)
          column.release
        end
      end
    end
  end

  it "round-trips any nesting with any options" do
    random = Random.new(17)
    with_checked_pool do |pool|
      60.times do |round|
        nulls = [0.0, 0.2, 1.0].sample(random)
        fields = Array.new(1 + random.rand(3)) { |i| Arrow::Field.new("c#{i}", random_type(random, 1 + random.rand(3)), nullable: nulls > 0) }
        schema = Arrow::Schema.new(fields)
        batches = Array.new(2) do
          size = random.rand(150)
          Arrow::RecordBatch.new(schema, fields.map { |field| random_array(random, field.data_type, size, nulls, pool).as(Arrow::ColumnArray) }, size)
        end
        options = PQ::WriterOptions.new(
          row_group_size: [30, 1_000].sample(random), page_rows: [7, 50, 20_000].sample(random), page_size: [100, 1 << 20].sample(random),
          use_dictionary: random.next_bool, data_page_version: 1 + random.rand(2), compression: [PQ::Compression::Snappy, PQ::Compression::Lz4Raw].sample(random),
        )
        io = IO::Memory.new
        PQ::Writer.write_batches(batches, schema, io, pool, options)
        expected = Array.new(fields.size) { |c| Rendered.rows(batches, c) }
        batches.each(&.release)
        found, read_schema = read(io, pool)
        read_schema.fields.map(&.data_type).should eq(fields.map(&.data_type))
        fail "round #{round}: #{fields.map(&.data_type)}" unless found == expected
      end
    end
  end

  it "writes them as lists of three levels, with statistics and an index for each leaf" do
    with_checked_pool do |pool|
      list = Arrow::ListArray.from_int64_lists([[5_i64, 1_i64], [] of Int64, nil, [9_i64]], pool: pool)
      schema = Arrow::Schema.new([Arrow::Field.new("l", list.data_type)])
      batch = Arrow::RecordBatch.new(schema, [list] of Arrow::ColumnArray)
      io = IO::Memory.new
      PQ::Writer.write_batches([batch], schema, io, pool, PQ::WriterOptions.new(page_rows: 2, field_ids: {"l" => 1, "l.element" => 2}))
      batch.release
      meta = PQ::Reader.read_metadata(io)
      meta.schema_elements.map(&.name).should eq(%w(schema l list element))
      meta.tree.fields[0].children[0].field_id.should eq(2)
      chunk = meta.row_groups[0].columns[0]
      chunk.path_in_schema.should eq(%w(l list element))
      chunk.num_values.should eq(5)
      stats = chunk.statistics.not_nil!
      stats.min_value.should eq(Slice[1_i64].to_unsafe_bytes)
      stats.null_count.should eq(2)
      PQ::Reader.read_offset_index(io, chunk).not_nil!.page_locations.map(&.first_row_index).should eq([0, 2])
      meta.row_groups[0].column?(0).should be_nil
      PQ::RowGroupPruner.can_prune?(meta.row_groups[0], meta.to_arrow_schema, [Arrow::Predicate.is_not_null("l")]).should be_false
    end
  end

  it "frees everything when the pool runs out at any point" do
    original = File.read(File.join(__DIR__, "fixtures", "pyarrow_nested.parquet")).to_slice
    failed = 0
    300.times do |i|
      pool = Arrow::MemoryPool.new(limit_bytes: 64_i64 * i)
      begin
        PQ::Reader.read_all(IO::Memory.new(original), pool: pool).each(&.release)
      rescue Arrow::Error
        failed += 1
      end
      pool.live_allocations.should eq(0)
    end
    failed.should be_close(150, 149)
  end

  it "survives damaged nested files" do
    random = Random.new(4)
    with_checked_pool do |pool|
      original = File.read(File.join(__DIR__, "fixtures", "pyarrow_nested.parquet")).to_slice
      failed = 0
      600.times do |i|
        damaged = original.dup
        (1 + random.rand(3)).times { damaged[random.rand(damaged.size)] = random.rand(256).to_u8 }
        damaged = damaged[0, random.rand(damaged.size)] if i % 10 == 0
        begin
          PQ::Reader.read_all(IO::Memory.new(damaged), pool: pool).each(&.release)
        rescue Arrow::Error
          failed += 1
        end
        pool.live_allocations.should eq(0)
      end
      failed.should be > 100
    end
  end
end
