require "./spec_helper"

describe Arrow::Parquet::Format do
  it "roundtrips through generic Arrow::File::Format and Arrow::File::Registry with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      registry = Arrow::File::Registry.new
      opts = Arrow::Parquet::WriterOptions.new(
        compression: Arrow::Parquet::Compression::Zstd,
        row_group_size: 2,
        use_dictionary: true,
        data_page_version: 2,
        bloom_filter_columns: ["tag"],
      )
      fmt = Arrow::Parquet::Format.new(writer_options: opts, pool: pool)
      registry.register(fmt)

      resolved_by_name = registry.for_name?("parquet")
      resolved_by_name.should_not be_nil
      resolved_by_path = registry.for_path?("s3://bucket/warehouse/events.parquet?versionId=7")
      resolved_by_path.should_not be_nil
      format : Arrow::File::Format = resolved_by_path.not_nil!

      format.name.should eq("parquet")
      format.file_extensions.should eq([".parquet"])

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
      ])

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["alpha", "alpha"], pool: pool),
        Arrow::Float64Array.from_nullable([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable([nil, nil], pool: pool),
        Arrow::Float64Array.from_nullable([nil, 40.0], pool: pool),
      ] of Arrow::ColumnArray)
      b3 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([5_i64, 6_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["gamma", "delta"], pool: pool),
        Arrow::Float64Array.from_nullable([50.0, 60.0], pool: pool),
      ] of Arrow::ColumnArray)

      io = IO::Memory.new
      written_rows = format.write_stream(io, Arrow::ArrayBatchStream.new(schema, [b1, b2, b3]))
      written_rows.should eq(6_i64)
      pool.used_bytes.should eq(0_i64)

      meta : Arrow::File::Metadata = format.read_metadata(io)
      meta.schema.column_names.should eq(["id", "tag", "score"])
      meta.row_count.should eq(6_i64)
      meta.row_group_count.should eq(3)

      # Projection + Predicate + Limit + Metrics via generic ReadOptions
      metrics = Arrow::Stats::ReadMetrics.new
      read_opts = Arrow::File::ReadOptions.new(
        projection: [0, 1],
        predicates: [Arrow::Predicate.gte("id", 3_i64)],
        limit: 3_i64,
        pool: pool,
        metrics: metrics,
      )
      out = format.read_all(io, read_opts)
      begin
        metrics.files_total.should eq(1_i64)
        metrics.files_pruned.should eq(0_i64)
        metrics.files_read.should eq(1_i64)
        metrics.row_groups_pruned.should eq(1_i64)
        metrics.row_groups_read.should eq(2_i64)
        metrics.rows_read.should eq(3_i64)

        ids = [] of Int64
        tags = [] of String?
        out.each do |batch|
          batch.schema.column_names.should eq(["id", "tag"])
          ids.concat(batch["id"].as(Arrow::Int64Array).to_a.map(&.not_nil!))
          tags.concat(batch["tag"].as(Arrow::Utf8ViewArray).to_a)
        end
        ids.should eq([3_i64, 4_i64, 5_i64])
        tags.should eq([nil, nil, "gamma"])
      ensure
        out.each(&.release)
      end

      # Exercise IsNull, IsNotNull, Not, AlwaysFalse, Neq, NotInList via Arrow::Predicate
      pq_meta = Arrow::Parquet::Reader.read_metadata(io)
      rg0, rg1, rg2 = pq_meta.row_groups[0], pq_meta.row_groups[1], pq_meta.row_groups[2]

      # AlwaysFalse prunes everything
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.always_false]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.always_false.not]).should be_false

      # IsNull prunes non-nullable columns and row groups with null_count == 0
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.is_null("id")]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.is_null("tag")]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Arrow::Predicate.is_null("tag")]).should be_false

      # IsNotNull prunes all-null row groups
      Arrow::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Arrow::Predicate.is_not_null("tag")]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.is_not_null("tag")]).should be_false

      # Neq & NotInList prune constant row groups (rg0 has tag = "alpha" for all rows)
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.neq("tag", "alpha")]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg2, schema, [Arrow::Predicate.neq("tag", "alpha")]).should be_false
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.not_in_list("tag", ["alpha", "beta"])]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg2, schema, [Arrow::Predicate.not_in_list("tag", ["alpha", "beta"])]).should be_false

      # Not combinator (De Morgan + operator negation + IS NULL negation)
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.lt("id", 10_i64).not]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Arrow::Predicate.is_not_null("tag").not]).should be_true
      Arrow::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Arrow::Predicate.is_null("tag").not]).should be_true

      # write_batches + open_stream + cancellation + limit = 0
      wb_batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([10_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["zeta"], pool: pool),
        Arrow::Float64Array.from_nullable([99.5], pool: pool),
      ] of Arrow::ColumnArray)
      io2 = IO::Memory.new
      begin
        format.write_batches(io2, schema, [wb_batch])
      ensure
        wb_batch.release
      end

      empty_stream = format.open_stream(io2, Arrow::File::ReadOptions.new(limit: 0_i64, pool: pool))
      empty_stream.collect_batches.should be_empty
      empty_stream.close

      af_metrics = Arrow::Stats::ReadMetrics.new
      af_batches = format.read_all(
        io2,
        Arrow::File::ReadOptions.new(predicates: [Arrow::Predicate.always_false], pool: pool, metrics: af_metrics),
      )
      af_batches.should be_empty
      af_metrics.files_total.should eq(1_i64)
      af_metrics.files_pruned.should eq(1_i64)
      af_metrics.files_read.should eq(0_i64)

      token = Arrow::CancellationToken.new
      token.cancel("cancelled by test")
      expect_raises(Arrow::CancelledError) do
        format.open_stream(io2, Arrow::File::ReadOptions.new(pool: pool, cancellation: token))
      end

      stream = format.open_stream(io2, Arrow::File::ReadOptions.new(pool: pool))
      begin
        got = stream.next_batch.not_nil!
        begin
          got["id"].as(Arrow::Int64Array).to_a.should eq([10_i64])
          got["tag"].as(Arrow::Utf8ViewArray).to_a.should eq(["zeta"])
        ensure
          got.release
        end
        stream.next_batch.should be_nil
      ensure
        stream.close
      end
    end
  end
end
