require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType
private alias F = Arrow::Field
private alias Key = Arrow::Parquet::SchemaElement

private VARIANT = {"ARROW:extension:name" => "arrow.parquet.variant"}

private def fixture(name : String) : IO::Memory
  IO::Memory.new(File.read(File.join(__DIR__, "fixtures", "#{name}.parquet")).to_slice)
end

private def binary(values : Array(String?), pool) : Arrow::BinaryViewArray
  Arrow::BinaryViewArray.from_nullable(values.map(&.try(&.to_slice)), pool: pool)
end

private def structure(columns : Hash(String, Arrow::ColumnArray)) : Arrow::StructArray
  Arrow::StructArray.new(columns.keys, columns.values, columns.first_value.length)
end

private def write(columns : Hash(String, {Arrow::ColumnArray, Hash(String, String)?}), pool, options = PQ::WriterOptions.new) : IO::Memory
  schema = Arrow::Schema.new(columns.map { |name, (column, metadata)| F.new(name, column.data_type, metadata: metadata) })
  batch = Arrow::RecordBatch.new(schema, columns.values.map(&.[0]))
  io = IO::Memory.new
  begin
    PQ::Writer.write_batches([batch], schema, io, pool, options)
  ensure
    batch.release
  end
  io
end

describe "Parquet extension types" do
  it "reads shredded Variant columns, and writes them back" do
    with_checked_pool do |pool|
      io = fixture("duckdb_variant")
      shown = nil
      3.times do
        meta = PQ::Reader.read_metadata(io)
        field = meta.schema.fields[1]
        field.data_type.should eq(T.struct_type([
          F.new("metadata", T.binary_view, nullable: false), F.new("value", T.binary_view),
          F.new("typed_value", T.struct_type([
            F.new("a", T.struct_type([F.new("value", T.binary_view), F.new("typed_value", T.int32)]), nullable: false),
            F.new("b", T.struct_type([F.new("value", T.binary_view), F.new("typed_value", T.utf8_view)]), nullable: false),
          ])),
        ]))
        field.metadata.not_nil!["ARROW:extension:name"].should eq("arrow.parquet.variant")
        meta.tree.fields[1].element.logical_type_name.should eq("VARIANT")
        meta.tree.fields[1].element.variant_version.should eq(1)
        batches = PQ::Reader.read_all(io, pool: pool)
        rows = Rendered.rows(batches, 1)
        rows.should eq(shown ||= rows)
        rows.should contain(%({"metadata":"0101000161","value":null,"typed_value":{"a":{"value":"1174657874","typed_value":null},"b":{"value":null,"typed_value":null}}},null,))
        io = IO::Memory.new
        PQ::Writer.write_batches(batches, meta.schema, io, pool)
        batches.each(&.release)
      end
      # One typed leaf is no Variant.
      meta = PQ::Reader.read_metadata(io)
      part = meta.tree.project(["v.typed_value.b.typed_value"])
      part.fields[0].field.metadata.should be_nil
      batches = PQ::Reader.read_all(io, pool: pool, paths: ["v.typed_value.b.typed_value"])
      Rendered.rows(batches, 0).should eq(%([{"typed_value":{"b":{"typed_value":"x"}}},{"typed_value":{"b":{"typed_value":null}}},null,{"typed_value":null}]))
      batches.each(&.release)
    end
  end

  it "writes what the specification says is required, whatever the Arrow type says" do
    with_checked_pool do |pool|
      element = structure({"value" => binary(["\u0000", nil], pool), "typed_value" => Arrow::Int64Array.from_nullable([nil, 5_i64], pool: pool)} of String => Arrow::ColumnArray)
      offsets = Arrow::AlignedBuffer.allocate(12, pool: pool, zero: true)
      offsets.as_ptr(Int32)[1] = offsets.as_ptr(Int32)[2] = 2
      list = Arrow::ListArray.new(offsets, element, 2)
      field = structure({"value" => binary([nil, "\u0000"], pool), "typed_value" => list} of String => Arrow::ColumnArray)
      variant = structure({
        "metadata" => binary(["m", "m"], pool), "typed_value" => structure({"list" => field} of String => Arrow::ColumnArray),
      } of String => Arrow::ColumnArray)
      io = write({"v" => {variant, VARIANT}} of String => {Arrow::ColumnArray, Hash(String, String)?}, pool)
      meta = PQ::Reader.read_metadata(io)
      required = [] of String
      visit = uninitialized PQ::SchemaNode -> Nil
      visit = ->(node : PQ::SchemaNode) do
        required << node.dotted_path unless node.nullable?
        node.children.each { |child| visit.call(child) }
      end
      meta.tree.fields.each { |node| visit.call(node) }
      required.should eq(["v.metadata", "v.typed_value.list", "v.typed_value.list.typed_value.element"])
      batches = PQ::Reader.read_all(io, pool: pool)
      Rendered.rows(batches, 0).should eq(%([{"metadata":"6d","typed_value":{"list":{"value":null,"typed_value":[{"value":"00","typed_value":null},{"value":null,"typed_value":5}]}}},{"metadata":"6d","typed_value":{"list":{"value":"00","typed_value":[]}}}]))
      batches.each(&.release)
    end
  end

  it "refuses Variant columns that are none" do
    with_checked_pool do |pool|
      {
        "metadata"  => structure({"value" => binary(["x"], pool)} of String => Arrow::ColumnArray),
        "\"extra\"" => structure({"metadata" => binary(["x"], pool), "extra" => binary(["x"], pool)} of String => Arrow::ColumnArray),
        "Int64"     => structure({"metadata" => binary(["x"], pool), "value" => Arrow::Int64Array.from_values([1_i64], pool: pool)} of String => Arrow::ColumnArray),
        "VARIANT"   => binary(["x"], pool),
      }.each do |message, column|
        expect_raises(Arrow::UnsupportedError, message) do
          write({"v" => {column.as(Arrow::ColumnArray), VARIANT}} of String => {Arrow::ColumnArray, Hash(String, String)?}, pool)
        end
      end
      expect_raises(Arrow::Error, "null") do
        column = structure({"metadata" => binary([nil], pool), "value" => binary(["x"], pool)} of String => Arrow::ColumnArray)
        write({"v" => {column.as(Arrow::ColumnArray), VARIANT}} of String => {Arrow::ColumnArray, Hash(String, String)?}, pool)
      end
    end
  end

  it "keeps geometries, their reference systems and edges" do
    with_checked_pool do |pool|
      io = fixture("geometry")
      meta = PQ::Reader.read_metadata(io)
      meta.schema.fields[-1].data_type.should eq(T.binary_view)
      meta.schema.fields[-1].metadata.should eq({"PARQUET:logical_type" => "GEOMETRY"})
      PQ::Reader.read_all(io, pool: pool).each(&.release)

      metadata = {
        "a" => {Key::LOGICAL_TYPE_KEY => "GEOMETRY", Key::CRS_KEY => "srid:5070"},
        "b" => {Key::LOGICAL_TYPE_KEY => "GEOGRAPHY", Key::EDGES_KEY => "KARNEY", Key::CRS_KEY => "OGC:CRS84"},
        "c" => {Key::LOGICAL_TYPE_KEY => "GEOGRAPHY"},
      }
      {true, false}.each do |stored|
        columns = {} of String => {Arrow::ColumnArray, Hash(String, String)?}
        metadata.each { |name, entries| columns[name] = {binary(["b", nil, "a"], pool).as(Arrow::ColumnArray), entries.as(Hash(String, String)?)} }
        meta = PQ::Reader.read_metadata(write(columns, pool, PQ::WriterOptions.new(store_arrow_schema: stored)))
        meta.schema.fields.map(&.metadata).should eq(metadata.values)
        # Geometries have no order, so there must not be bounds.
        meta.row_groups[0].columns.map(&.statistics.try(&.min_value)).should eq([nil, nil, nil])
      end
      expect_raises(Arrow::UnsupportedError, "FLAT") do
        write({"g" => {binary(["x"], pool).as(Arrow::ColumnArray), {Key::LOGICAL_TYPE_KEY => "GEOGRAPHY", Key::EDGES_KEY => "FLAT"}.as(Hash(String, String)?)}}, pool)
      end
    end
  end

  it "maps UUID, JSON, BSON, ENUM and times in UTC" do
    with_checked_pool do |pool|
      times = Arrow::Int64Array.from_values([5_i64], pool: pool)
      columns = {
        "uuid" => {Arrow::FixedSizeBinaryArray.from_values([Bytes.new(16, 1)], 16, pool: pool), {"ARROW:extension:name" => "arrow.uuid"}},
        "json" => {Arrow::Utf8ViewArray.from_values(["{}"], pool: pool), {"ARROW:extension:name" => "arrow.json"}},
        "bson" => {binary(["x"], pool), {PQ::SchemaElement::LOGICAL_TYPE_KEY => "BSON"}},
        "enum" => {Arrow::Utf8ViewArray.from_values(["A"], pool: pool), {PQ::SchemaElement::LOGICAL_TYPE_KEY => "ENUM"}},
        "time" => {Arrow::Int64Array.new(times.values.retain, 1, nil, T.time64(Arrow::TimeUnit::Microsecond)), {PQ::SchemaElement::LOGICAL_TYPE_KEY => "TIME(MICROS,true)"}},
      }
      times.release
      typed = {} of String => {Arrow::ColumnArray, Hash(String, String)?}
      columns.each { |name, (column, entries)| typed[name] = {column.as(Arrow::ColumnArray), entries.as(Hash(String, String)?)} }
      io = write(typed, pool)
      meta = PQ::Reader.read_metadata(io)
      meta.tree.leaves.map(&.element.logical_type_name).should eq(["UUID", "JSON", "BSON", "ENUM", "TIME(MICROS,true)"])
      meta.tree.leaves.map(&.element.converted_type).should eq([nil, PQ::ConvertedType::Json, PQ::ConvertedType::Bson, PQ::ConvertedType::Enum, PQ::ConvertedType::TimeMicros])
      meta.schema.fields.map { |field| field.metadata.not_nil!["ARROW:extension:name"]? }.should eq(["arrow.uuid", "arrow.json", nil, nil, nil])
      batches = PQ::Reader.read_all(io, pool: pool)
      batches[0].columns.map { |column| Rendered.column(column) }.should eq([%(["#{"01" * 16}"]), %(["{}"]), %(["78"]), %(["A"]), "[5]"])
      batches.each(&.release)
    end
  end
end
