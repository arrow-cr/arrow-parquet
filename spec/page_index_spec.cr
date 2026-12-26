require "./spec_helper"

private alias PQ = Arrow::Parquet
private alias Pred = Arrow::Predicate

private ROWS = 4_000

private record Row, id : Int64, x : Float64?, s : String?, d : Int128? do
  # NaN is not equal to itself.
  def without_nan
    {id, x.try { |value| value.nan? ? "NaN" : value }, s, d}
  end
end

private def make_rows(random : Random) : Array(Row)
  Array.new(ROWS) do |i|
    Row.new(
      id: (i // 3).to_i64,
      x: random.rand(9) == 0 ? nil : random.rand(500) == 0 ? Float64::NAN : (i // 50 - 40) / 2,
      s: i // 100 % 7 == 0 ? nil : "key #{(i // 10).to_s.rjust(5, '0')}#{"-long" * (i % 20)}",
      d: random.rand(5) == 0 ? nil : (ROWS - i).to_i128,
    )
  end
end

private def make_file(rows : Array(Row), pool, options) : IO::Memory
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("x", Arrow::DataType.float64),
    Arrow::Field.new("s", Arrow::DataType.utf8_view),
    Arrow::Field.new("d", Arrow::DataType.decimal128(12, 2)),
  ])
  batch = Arrow::RecordBatch.new(schema, [
    Arrow::Int64Array.from_values(rows.map(&.id), pool: pool),
    Arrow::Float64Array.from_nullable(rows.map(&.x), pool: pool),
    Arrow::Utf8ViewArray.from_nullable(rows.map(&.s), pool: pool),
    Arrow::Decimal128Array.from_nullable(rows.map(&.d), pool: pool, data_type: Arrow::DataType.decimal128(12, 2)),
  ] of Arrow::ColumnArray)
  io = IO::Memory.new
  PQ::Writer.write_batches([batch], schema, io, pool, options)
  batch.release
  io
end

private def rows_of(batch : Arrow::RecordBatch) : Array(Row)
  ids = batch.columns[0].as(Arrow::Int64Array)
  xs = batch.columns[1].as(Arrow::Float64Array)
  strings = batch.columns[2].as(Arrow::Utf8ViewArray)
  decimals = batch.columns[3].as(Arrow::Decimal128Array)
  Array.new(batch.row_count) do |i|
    Row.new(ids.values_ptr[i], xs.null?(i) ? nil : xs.values_ptr[i], strings.null?(i) ? nil : strings[i],
      decimals.null?(i) ? nil : decimals.values_ptr[i])
  end
end

private def holds?(op : Arrow::PredicateOp, a, b) : Bool
  case op
  in .eq?  then a == b
  in .neq? then a != b
  in .lt?  then a < b
  in .lte? then a <= b
  in .gt?  then a > b
  in .gte? then a >= b
  end
end

# What SQL makes of `pred` for `row`, or `nil` for unknown.
private def matches?(pred : Pred, row : Row) : Bool?
  value = case pred.column
          when "id" then row.id
          when "x"  then row.x
          when "s"  then row.s
          when "d"  then row.d
          end
  case pred.kind
  when .is_null?     then value.nil?
  when .is_not_null? then !value.nil?
  when .not?         then matches?(pred.left.not_nil!, row).try { |found| !found }
  when .and?
    both = {matches?(pred.left.not_nil!, row), matches?(pred.right.not_nil!, row)}
    both.includes?(false) ? false : both.includes?(nil) ? nil : true
  when .or?
    both = {matches?(pred.left.not_nil!, row), matches?(pred.right.not_nil!, row)}
    both.includes?(true) ? true : both.includes?(nil) ? nil : false
  when .in_list?
    return nil if value.nil?
    pred.values.not_nil!.includes?(value) != pred.negated?
  when .compare?
    target = pred.value
    case {value, target}
    when {Int64, Int64}     then holds?(pred.op, value.as(Int64), target.as(Int64))
    when {Float64, Float64} then holds?(pred.op, value.as(Float64), target.as(Float64))
    when {String, String}   then holds?(pred.op, value.as(String), target.as(String))
    when {Int128, Int128}   then holds?(pred.op, value.as(Int128), target.as(Int128))
    end
  else raise "unexpected #{pred.kind}"
  end
end

private def random_predicate(random : Random, depth : Int32) : Pred
  if depth > 0 && random.rand(5) > 0
    left = random_predicate(random, depth - 1)
    case random.rand(3)
    when 0 then return left.not
    when 1 then return Pred.and(left, random_predicate(random, depth - 1))
    else        return Pred.or(left, random_predicate(random, depth - 1))
    end
  end
  column = %w(id x s d).sample(random)
  value = -> do
    case column
    when "id" then random.rand(ROWS // 3).to_i64.as(PQ::PredicateValue)
    when "x"  then ((random.rand(80) - 40) / 2).as(PQ::PredicateValue)
    when "s"  then "key #{random.rand(ROWS // 10).to_s.rjust(5, '0')}".as(PQ::PredicateValue)
    else           random.rand(ROWS).to_i128.as(PQ::PredicateValue)
    end
  end
  case random.rand(8)
  when 0 then Pred.is_null(column)
  when 1 then Pred.is_not_null(column)
  when 2 then Pred.in_list(column, [value.call, value.call])
  when 3 then Pred.not_in_list(column, [value.call])
  else        Pred.new(Pred::Kind::Compare, column: column, op: Arrow::PredicateOp.values.sample(random), value: value.call)
  end
end

describe "Parquet page index" do
  it "locates every page and describes its values" do
    with_checked_pool do |pool|
      io = make_file(make_rows(Random.new(1)), pool, PQ::WriterOptions.new(page_rows: 500, row_group_size: 2_000))
      meta = PQ::Reader.read_metadata(io)
      meta.row_groups.size.should eq(2)
      chunk = meta.row_groups[1].columns[0]
      offsets = PQ::Reader.read_offset_index(io, chunk).not_nil!
      offsets.page_locations.map(&.first_row_index).should eq([0, 500, 1000, 1500])
      offsets.page_locations[0].offset.should eq(chunk.data_page_offset)
      offsets.page_locations.sum(&.compressed_page_size).should eq(chunk.total_compressed_size)

      bounds = PQ::Reader.read_column_index(io, chunk).not_nil!
      bounds.boundary_order.should eq(PQ::ColumnIndex::BoundaryOrder::Ascending)
      bounds.statistics(0).min_value.should eq(Slice[666_i64].to_unsafe_bytes)
      bounds.statistics(3).max_value.should eq(Slice[1333_i64].to_unsafe_bytes)
      bounds.statistics(3).null_count.should eq(0)

      descending = PQ::Reader.read_column_index(io, meta.row_groups[1].columns[3]).not_nil!
      descending.boundary_order.should eq(PQ::ColumnIndex::BoundaryOrder::Descending)
    end
  end

  it "marks pages without values and shortens long bounds to ones that still hold" do
    with_checked_pool do |pool|
      rows = make_rows(Random.new(1))
      io = make_file(rows, pool, PQ::WriterOptions.new(page_rows: 100, row_group_size: ROWS))
      meta = PQ::Reader.read_metadata(io)
      bounds = PQ::Reader.read_column_index(io, meta.row_groups[0].columns[2]).not_nil!
      bounds.null_pages.map_with_index { |null, i| i if null }.compact.should eq([0, 7, 14, 21, 28, 35])
      bounds.size.times do |page|
        stats = bounds.statistics(page)
        next stats.null_count.should eq(100) if bounds.null_pages[page]
        values = rows[page * 100, 100].compact_map(&.s)
        min, max = stats.min_value.not_nil!, stats.max_value.not_nil!
        Math.max(min.size, max.size).should be <= 64
        (min <= values.min.to_slice).should be_true
        (max >= values.max.to_slice).should be_true
      end
    end
  end

  it "leaves out only rows that do not match" do
    with_checked_pool do |pool|
      random = Random.new(99)
      rows = make_rows(random)
      skipped = 0
      [1, 2].each do |version|
        options = PQ::WriterOptions.new(page_rows: 100 + version * 30, page_size: 4_000, row_group_size: 1_700, data_page_version: version, use_dictionary: version == 2)
        io = make_file(rows, pool, options)
        meta = PQ::Reader.read_metadata(io)
        60.times do
          predicate = random_predicate(random, 3)
          batches = PQ::Reader.read_all(io, pool: pool, predicates: [predicate], metadata: meta)
          found = batches.flat_map { |batch| rows_of(batch) }
          batches.each(&.release)
          skipped += rows.size - found.size
          wanted = rows.select { |row| matches?(predicate, row) }
          got = found.select { |row| matches?(predicate, row) }
          fail "#{predicate}: #{got.size} rows instead of #{wanted.size}" if got.map(&.without_nan) != wanted.map(&.without_nan)
        end
      end
      skipped.should be > 30 * ROWS
    end
  end

  it "reads whole row groups without an index or when asked to" do
    with_checked_pool do |pool|
      rows = make_rows(Random.new(1))
      predicates = [Pred.lt("id", 10_i64)]
      plain = make_file(rows, pool, PQ::WriterOptions.new(page_rows: 100, write_page_index: false))
      meta = PQ::Reader.read_metadata(plain)
      meta.row_groups[0].columns[0].offset_index_offset.should be_nil
      PQ::Reader.read_offset_index(plain, meta.row_groups[0].columns[0]).should be_nil
      PQ::RowGroupPruner.row_ranges(plain, meta.row_groups[0], meta.to_arrow_schema, predicates).should be_nil

      io = make_file(rows, pool, PQ::WriterOptions.new(page_rows: 100))
      meta = PQ::Reader.read_metadata(io)
      PQ::RowGroupPruner.row_ranges(io, meta.row_groups[0], meta.to_arrow_schema, predicates).should eq([0_i64...100_i64])
      { {true, 100}, {false, ROWS} }.each do |prune, count|
        stream = PQ::RowGroupBatchStream.new(io, meta, meta.to_arrow_schema, predicates: predicates, pool: pool, prune_pages: prune)
        batch = stream.next_batch.not_nil!
        batch.row_count.should eq(count)
        batch.release
        stream.close
      end

      store = ObjectStore::MemoryObjectStore.new
      store.put("a.parquet", io.to_slice)
      batches = PQ::Reader.read_all(store, "a.parquet", pool: pool, predicates: predicates)
      batches.map(&.row_count).should eq([100])
      batches.each(&.release)
    end
  end

  it "raises Arrow::Error or ignores the index when it is damaged" do
    with_checked_pool do |pool|
      rows = make_rows(Random.new(1))
      io = make_file(rows, pool, PQ::WriterOptions.new(page_rows: 300))
      meta = PQ::Reader.read_metadata(io)
      chunk = meta.row_groups[0].columns[0]
      first = chunk.column_index_offset.not_nil!
      random = Random.new(5)
      300.times do
        damaged = io.to_slice.dup
        (1 + random.rand(3)).times { damaged[first + random.rand(damaged.size - 200 - first)] = random.rand(256).to_u8 }
        begin
          PQ::Reader.read_all(IO::Memory.new(damaged), pool: pool, predicates: [Pred.gt("id", 700_i64)], metadata: meta).each(&.release)
        rescue Arrow::Error
        end
      end
    end
  end
end
