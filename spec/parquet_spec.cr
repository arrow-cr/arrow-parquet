require "./spec_helper"

describe "Querious Native Apache Parquet Reader & Writer" do
  it "roundtrips GZIP and Uncompressed Parquet files with nulls, timestamps, booleans, and Utf8View strings" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
        Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: true),
        Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: true),
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64], pool: pool, data_type: schema[1].data_type),
        Querious::Columnar::Float64Array.from_nullable([10.5, nil, 30.25, 45.0], pool: pool),
        Querious::Columnar::BooleanArray.from_nullable([true, false, nil, true], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["east", nil, "very-long-out-of-line-region-name", "west"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src_tbl = session.register_batches("src", schema, [batch])

      [Querious::IOFormat::Parquet::Compression::Uncompressed, Querious::IOFormat::Parquet::Compression::Gzip].each do |codec|
        uri = "mem://test_#{codec}.parquet"
        opts = Querious::IOFormat::Parquet::WriterOptions.new(compression: codec, row_group_size: 4)
        written = session.write_parquet(session.sql("SELECT * FROM src"), uri, opts)
        written.should eq(4_i64)

        # Verify valid PAR1 leading and trailing magic bytes
        store, path = session.object_stores.resolve(uri)
        raw_bytes = store.get(path)
        raw_bytes[0, 4].should eq("PAR1".to_slice)
        raw_bytes[raw_bytes.size - 4, 4].should eq("PAR1".to_slice)

        pq_tbl = session.register_parquet("pq_#{codec}", uri)
        pq_tbl.schema.column_names.should eq(["id", "ts", "price", "active", "region"])
        pq_tbl.metadata.num_rows.should eq(4_i64)

        out = session.collect(session.sql("SELECT * FROM pq_#{codec}"))
        out.size.should eq(1)
        b = out[0]
        b["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        b["ts"].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64, 400_i64])
        b["price"].as(Querious::Columnar::Float64Array).to_a.should eq([10.5, nil, 30.25, 45.0])
        b["active"].as(Querious::Columnar::BooleanArray).to_a.should eq([true, false, nil, true])
        b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", nil, "very-long-out-of-line-region-name", "west"])
        out.each(&.release)
      end

      src_tbl.release
    end
  end

  it "prunes entire Parquet row groups using min/max statistics and pushes projections down" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
        Querious::Columnar::Field.new("unused", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      # 3 distinct sorted row groups: prices [1..10], [100..110], [500..600]
      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([5.0, 10.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["a", "b"], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([100.0, 110.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["c", "d"], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b3 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([5_i64, 6_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([500.0, 600.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["e", "f"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src = session.register_batches("src", schema, [b1, b2, b3])
      opts = Querious::IOFormat::Parquet::WriterOptions.new(row_group_size: 2)
      session.write_parquet(session.sql("SELECT * FROM src"), "mem://partitioned.parquet", opts)

      pq = session.register_parquet("pq_sales", "mem://partitioned.parquet")
      pq.metadata.row_groups.size.should eq(3)

      query = session.sql("SELECT id, price FROM pq_sales WHERE price > 250.0")
      phys = session.create_physical_plan(query)
      explained = phys.explain

      # Row groups 1 and 2 (max 10.0 and 110.0) MUST be pruned; `unused` MUST be projected out!
      explained.should contain("row_groups=1/3")
      explained.should contain("pruned=2")
      explained.should contain("projection=[id, price]")

      out = session.collect(query)
      out.size.should eq(1)
      out[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([5_i64, 6_i64])
      out[0]["price"].as(Querious::Columnar::Float64Array).to_a.should eq([500.0, 600.0])

      out.each(&.release)
      src.release
    end
  end
end
