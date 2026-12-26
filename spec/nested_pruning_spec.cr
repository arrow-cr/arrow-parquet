require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias P = Arrow::Predicate
private alias T = Arrow::DataType

private ROWS = 1000

# Each row group has 250 rows, and `s` is null in every tenth row.
private def file(pool, **options) : IO::Memory
  t = Arrow::StructArray.new(["d"], ([
    Arrow::Decimal128Array.from_nullable(Array.new(ROWS) { |i| (i * 100).to_i128 }, 12, 2, pool: pool),
  ] of Arrow::ColumnArray), ROWS)
  s = Arrow::StructArray.new(["x", "name", "t"], ([
    Arrow::Int64Array.from_values(Array.new(ROWS, &.to_i64), pool: pool),
    Arrow::Utf8ViewArray.from_nullable(Array.new(ROWS) { |i| i < 250 ? nil : "n#{i // 250}-#{i * 7919 % 100}" }, pool: pool),
    t,
  ] of Arrow::ColumnArray), ROWS, Arrow::ValidityBitmap.from_bools(Array.new(ROWS) { |i| i % 10 != 0 }, pool: pool))
  ids = Arrow::Int64Array.from_values(Array.new(ROWS, &.to_i64), pool: pool)
  schema = Arrow::Schema.new([Arrow::Field.new("s", s.data_type), Arrow::Field.new("id", T.int64, nullable: false)])
  batch = Arrow::RecordBatch.new(schema, [s, ids] of Arrow::ColumnArray)
  io = IO::Memory.new
  PQ::Writer.write_batches([batch], schema, io, pool, PQ::WriterOptions.new(**options, row_group_size: 250))
  batch.release
  io
end

private def ids(io : IO, predicate : P, pool, metrics = PQ::ReadMetrics.new) : Array(Int64)
  batches = PQ::Reader.read_all(io, pool: pool, projection: [1], predicates: [predicate], metrics: metrics)
  batches.flat_map { |batch| Array.new(batch.row_count) { |i| batch[0].as(Arrow::Int64Array).raw_value(i) } }
ensure
  batches.try(&.each(&.release))
end

describe "Pruning by fields of structs" do
  it "skips row groups by statistics" do
    with_checked_pool do |pool|
      io = file(pool, write_page_index: false)
      {
        P.gte("s.x", 600)                               => (500...1000),
        P.lt("s.x", 250).or(P.eq("s.x", 999))           => nil,
        P.eq("s.t.d", 300_i128 * 100)                   => (250...500),
        P.lt("s.t.d", 250_i128 * 100)                   => (0...250),
        P.is_not_null("s.name")                         => (250...1000),
        P.gt("s.name", "n3").and(P.gt("s.x", 10))       => (750...1000),
        P.lt("s.x", 750).not                            => (750...1000),
        P.in_list("s.name", ["n1-1", "n2-1"] of String) => (250...750),
        P.is_null("s.x")                                => (0...1000),
        P.eq("s.gone", 5)                               => (0...1000),
        P.eq("s", 5)                                    => (0...1000),
        P.eq("s.t", 5)                                  => (0...1000),
      }.each do |predicate, kept|
        expected = kept ? kept.map(&.to_i64).to_a : (0_i64...250_i64).to_a + (750_i64...1000_i64).to_a
        {predicate, ids(io, predicate, pool)}.should eq({predicate, expected})
      end
    end
  end

  it "skips pages by the index" do
    with_checked_pool do |pool|
      io = file(pool, page_rows: 50)
      found = ids(io, P.eq("s.x", 333), pool)
      found.should contain(333)
      found.size.should be <= 50
      # Every page has a row without the struct.
      ids(io, P.is_null("s.x"), pool).size.should eq(ROWS)
    end
  end

  it "uses Bloom filters" do
    with_checked_pool do |pool|
      io = file(pool, bloom_filter_columns: ["s.name"], write_page_index: false)
      metrics = PQ::ReadMetrics.new
      # Between the bounds of the third row group.
      ids(io, P.eq("s.name", "n2-51x"), pool, metrics).should be_empty
      metrics.bloom_pruned.should eq(1)
      ids(io, P.eq("s.name", "n2-51"), pool).should eq((500_i64...750_i64).to_a)

      # The block of `prune_row_group` only knows about columns of their own.
      meta = PQ::Reader.read_metadata(io)
      asked = [] of Int32
      PQ::RowGroupPruner.prune_row_group(meta.row_groups[2], meta.to_arrow_schema, [P.eq("s.name", "n2-51x")]) { |column| asked << column; nil }.should eq({false, false})
      asked.should be_empty
      PQ::RowGroupPruner.prune_leaves(meta.row_groups[2], meta.to_arrow_schema, [P.eq("s.name", "n2-51x")]) do |chunk, leaf|
        chunk.path_in_schema.should eq(["s", "name"])
        leaf.should eq(1)
        PQ::Reader.read_bloom_filter(io, chunk)
      end.should eq({true, true})
    end
  end

  it "uses the shortened bounds of long fixed-size values" do
    with_checked_pool do |pool|
      keys = Array.new(600) { |i| Bytes.new(100) { |k| k < 2 ? (i // 100 + 1).to_u8 : (k == 99 ? i.to_u8! : 7_u8) } }
      array = Arrow::FixedSizeBinaryArray.from_nullable(keys, 100, pool: pool)
      ids = Arrow::Int64Array.from_values(Array.new(600, &.to_i64), pool: pool)
      schema = Arrow::Schema.new([Arrow::Field.new("key", array.data_type), Arrow::Field.new("id", T.int64)])
      batch = Arrow::RecordBatch.new(schema, [array, ids] of Arrow::ColumnArray)
      io = IO::Memory.new
      PQ::Writer.write_batches([batch], schema, io, pool, PQ::WriterOptions.new(page_rows: 100))
      batch.release
      ids(io, P.eq("key", keys[250]), pool).should eq((200_i64...300_i64).to_a)
      ids(io, P.gt("key", keys[450]), pool).should eq((400_i64...600_i64).to_a)
      ids(io, P.neq("key", keys[0]), pool).size.should eq(600)
    end
  end
end
