require "file_utils"
require "json"
require "../src/querious-parquet"

# Self-contained bidirectional external interoperability validation suite between
# `querious-parquet` and DuckDB CLI (`duckdb`).
#
# Run from shards/querious-parquet:
#   crystal run -Dexecution_context interop/validate.cr

class ValidationRunner
  getter passed = 0
  getter failed = 0
  getter failures = [] of String

  def section(name : String, &) : Nil
    print "  [RUN ] #{name} ... "
    STDOUT.flush
    t0 = Time.instant
    begin
      yield
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @passed += 1
      puts "PASS (#{elapsed_ms}ms)"
    rescue ex
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @failed += 1
      msg = "#{name}: #{ex.class}: #{ex.message}"
      @failures << msg
      puts "FAIL (#{elapsed_ms}ms)"
      puts "         #{ex.class}: #{ex.message}"
      if bt = ex.backtrace?
        bt.first(8).each { |line| puts "           #{line}" }
      end
    end
  end

  def assert(cond : Bool, msg : String) : Nil
    raise "Assertion failed: #{msg}" unless cond
  end

  def assert_eq(actual, expected, msg : String = "") : Nil
    unless actual == expected
      prefix = msg.empty? ? "" : "#{msg}: "
      raise "Assertion failed: #{prefix}expected #{expected.inspect}, got #{actual.inspect}"
    end
  end
end

def with_checked_pool(& : Querious::Columnar::MemoryPool ->) : Nil
  pool = Querious::Columnar::MemoryPool.new
  begin
    yield pool
    if pool.used_bytes != 0_i64
      raise "MemoryPool leak detected: used_bytes=#{pool.used_bytes} (expected 0)"
    end
    if pool.live_allocations != 0_i64
      raise "MemoryPool leak detected: live_allocations=#{pool.live_allocations} (expected 0)"
    end
  ensure
    pool.trim_cache
  end
end

def run_duckdb(sql : String, json_mode : Bool = false) : String
  args = json_mode ? ["-json", "-c", sql] : ["-csv", "-noheader", "-c", sql]
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run("duckdb", args, output: out_io, error: err_io)
  unless status.success?
    raise "duckdb failed (exit=#{status.exit_code}):\nSQL: #{sql}\nSTDOUT: #{out_io}\nSTDERR: #{err_io}"
  end
  out_io.to_s
end

def sql_escape(path : String) : String
  path.gsub("'", "''")
end

def build_rich_dataset(n : Int32, pool : Querious::Columnar::MemoryPool) : {Querious::Columnar::Schema, Querious::Columnar::RecordBatch}
  ts_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Microsecond, nil)
  d32_dt = Querious::Columnar::DataType.date32
  list_dt = Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64)

  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("i32_opt", Querious::Columnar::DataType.int32, nullable: true),
    Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: true),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("note", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("day", d32_dt, nullable: true),
    Querious::Columnar::Field.new("ts", ts_dt, nullable: true),
    Querious::Columnar::Field.new("all_null", Querious::Columnar::DataType.int32, nullable: true),
    Querious::Columnar::Field.new("tags_json", list_dt, nullable: true),
  ])

  regions = ["us-east-1", "us-west-2", "eu-central-1", "ap-south-1"]
  ids = Array(Int64).new(n) { |i| i.to_i64 + 1_i64 }
  i32s = Array(Int32?).new(n) { |i| i % 7 == 0 ? nil : (i * 11 - 500) }
  scores = Array(Float64?).new(n) { |i| i % 9 == 0 ? nil : ((i * 25) / 100.0) }
  flags = Array(Bool?).new(n) { |i| i % 11 == 0 ? nil : (i % 2 == 0) }
  regs = Array(String?).new(n) { |i| i % 13 == 0 ? nil : regions[i % regions.size] }
  notes = Array(String?).new(n) do |i|
    if i % 10 == 0
      nil
    elsif i % 17 == 0
      ""
    else
      "item-#{i}-payload-#{i % 5}"
    end
  end
  days = Array(Int32?).new(n) { |i| i % 15 == 0 ? nil : (19_723 + (i % 90)) } # 2024-01-01 + offset
  tss = Array(Int64?).new(n) { |i| i % 14 == 0 ? nil : (1_704_067_200_000_000_i64 + i.to_i64 * 1_000_000_i64) }
  all_nulls = Array(Int32?).new(n, nil)
  tag_lists = Array(Array(Int64)?).new(n) do |i|
    if i % 8 == 0
      nil
    elsif i % 6 == 0
      [] of Int64
    else
      [i.to_i64, i.to_i64 * 10_i64]
    end
  end

  batch = Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ids, pool: pool),
    Querious::Columnar::Int32Array.from_nullable(i32s, pool: pool),
    Querious::Columnar::Float64Array.from_nullable(scores, pool: pool),
    Querious::Columnar::BooleanArray.from_nullable(flags, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(regs, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(notes, pool: pool),
    Querious::Columnar::Int32Array.from_nullable(days, pool: pool, data_type: d32_dt),
    Querious::Columnar::Int64Array.from_nullable(tss, pool: pool, data_type: ts_dt),
    Querious::Columnar::Int32Array.from_nullable(all_nulls, pool: pool),
    Querious::Columnar::ListArray.from_int64_lists(tag_lists, pool: pool),
  ] of Querious::Columnar::ColumnArray)

  {schema, batch}
end

runner = ValidationRunner.new
tmp_dir = "/tmp/querious_parquet_interop_#{Process.pid}"
Dir.mkdir_p(tmp_dir)

begin
  duckdb_ver = run_duckdb("SELECT version();").strip
  puts "=== Querious-Parquet <-> DuckDB (#{duckdb_ver}) Bidirectional Interop ==="
  puts ""

  puts "--- Direction 1: querious-parquet -> DuckDB ---"

  codec_cases = [
    {"uncompressed_v1", Querious::IOFormat::Parquet::Compression::Uncompressed, false, 1},
    {"snappy_dict_v1", Querious::IOFormat::Parquet::Compression::Snappy, true, 1},
    {"zstd_dict_v2", Querious::IOFormat::Parquet::Compression::Zstd, true, 2},
  ]

  n_rows = 320
  codec_cases.each do |label, codec, use_dict, page_ver|
    runner.section("Crystal -> DuckDB (#{label}, nulls, dict=#{use_dict}, v#{page_ver}, list/nested)") do
      with_checked_pool do |pool|
        schema, batch = build_rich_dataset(n_rows, pool)
        pq_path = File.join(tmp_dir, "cr_#{label}.parquet")
        begin
          opts = Querious::IOFormat::Parquet::WriterOptions.new(
            compression: codec,
            row_group_size: 128,
            use_dictionary: use_dict,
            data_page_version: page_ver,
          )
          File.open(pq_path, "wb") do |io|
            written = Querious::IOFormat::Parquet::Writer.write_batches([batch], schema, io, pool, opts)
            runner.assert_eq(written, n_rows.to_i64, "written row count")
          end

          # Verify aggregates & null counts in DuckDB
          esc = sql_escape(pq_path)
          agg_json = JSON.parse(run_duckdb(<<-SQL, json_mode: true))
            SELECT
              COUNT(*)::BIGINT AS cnt,
              SUM(id)::BIGINT AS sum_id,
              COUNT(i32_opt)::BIGINT AS nn_i32,
              SUM(i32_opt)::BIGINT AS sum_i32,
              COUNT(score)::BIGINT AS nn_score,
              ROUND(SUM(score), 4) AS sum_score,
              COUNT(flag)::BIGINT AS nn_flag,
              SUM(CASE WHEN flag THEN 1 ELSE 0 END)::BIGINT AS true_cnt,
              COUNT(region)::BIGINT AS nn_region,
              COUNT(DISTINCT region)::BIGINT AS dist_region,
              COUNT(note)::BIGINT AS nn_note,
              COUNT(day)::BIGINT AS nn_day,
              COUNT(ts)::BIGINT AS nn_ts,
              COUNT(all_null)::BIGINT AS nn_all_null,
              COUNT(tags_json)::BIGINT AS nn_tags
            FROM read_parquet('#{esc}');
          SQL
          row = agg_json.as_a[0]

          expected_sum_id = (1..n_rows).sum(&.to_i64)
          expected_nn_i32 = (0...n_rows).count { |i| i % 7 != 0 }.to_i64
          expected_sum_i32 = (0...n_rows).sum { |i| i % 7 == 0 ? 0_i64 : (i * 11 - 500).to_i64 }
          expected_nn_score = (0...n_rows).count { |i| i % 9 != 0 }.to_i64
          expected_sum_score = ((0...n_rows).sum { |i| i % 9 == 0 ? 0.0 : (i * 25) / 100.0 }).round(4)
          expected_nn_flag = (0...n_rows).count { |i| i % 11 != 0 }.to_i64
          expected_true_cnt = (0...n_rows).count { |i| i % 11 != 0 && i % 2 == 0 }.to_i64
          expected_nn_region = (0...n_rows).count { |i| i % 13 != 0 }.to_i64
          expected_nn_note = (0...n_rows).count { |i| i % 10 != 0 }.to_i64
          expected_nn_day = (0...n_rows).count { |i| i % 15 != 0 }.to_i64
          expected_nn_ts = (0...n_rows).count { |i| i % 14 != 0 }.to_i64
          expected_nn_tags = (0...n_rows).count { |i| i % 8 != 0 }.to_i64

          runner.assert_eq(row["cnt"].as_i64, n_rows.to_i64, "cnt")
          runner.assert_eq(row["sum_id"].as_i64, expected_sum_id, "sum_id")
          runner.assert_eq(row["nn_i32"].as_i64, expected_nn_i32, "nn_i32")
          runner.assert_eq(row["sum_i32"].as_i64, expected_sum_i32, "sum_i32")
          runner.assert_eq(row["nn_score"].as_i64, expected_nn_score, "nn_score")
          runner.assert((row["sum_score"].as_f - expected_sum_score).abs < 1e-3, "sum_score mismatch: #{row["sum_score"]} vs #{expected_sum_score}")
          runner.assert_eq(row["nn_flag"].as_i64, expected_nn_flag, "nn_flag")
          runner.assert_eq(row["true_cnt"].as_i64, expected_true_cnt, "true_cnt")
          runner.assert_eq(row["nn_region"].as_i64, expected_nn_region, "nn_region")
          runner.assert_eq(row["dist_region"].as_i64, 4_i64, "dist_region")
          runner.assert_eq(row["nn_note"].as_i64, expected_nn_note, "nn_note")
          runner.assert_eq(row["nn_day"].as_i64, expected_nn_day, "nn_day")
          runner.assert_eq(row["nn_ts"].as_i64, expected_nn_ts, "nn_ts")
          runner.assert_eq(row["nn_all_null"].as_i64, 0_i64, "nn_all_null")
          runner.assert_eq(row["nn_tags"].as_i64, expected_nn_tags, "nn_tags")

          # Verify cell-by-cell row parity on DuckDB JSON output (including list JSON payload)
          rows_json = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
            SELECT id, i32_opt, flag, region, note, tags_json
            FROM read_parquet('#{esc}')
            ORDER BY id;
          SQL
          runner.assert_eq(rows_json.size, n_rows, "ordered row count")
          regions = ["us-east-1", "us-west-2", "eu-central-1", "ap-south-1"]
          n_rows.times do |i|
            r = rows_json[i]
            runner.assert_eq(r["id"].as_i64, i.to_i64 + 1_i64, "row #{i} id")
            exp_i32 = i % 7 == 0 ? nil : (i * 11 - 500).to_i64
            runner.assert_eq(r["i32_opt"].as_i64?, exp_i32, "row #{i} i32_opt")
            exp_flag = i % 11 == 0 ? nil : (i % 2 == 0)
            runner.assert_eq(r["flag"].as_bool?, exp_flag, "row #{i} flag")
            exp_reg = i % 13 == 0 ? nil : regions[i % regions.size]
            runner.assert_eq(r["region"].as_s?, exp_reg, "row #{i} region")
            exp_tags = if i % 8 == 0
                         nil
                       elsif i % 6 == 0
                         "[]"
                       else
                         "[#{i},#{i * 10}]"
                       end
            runner.assert_eq(r["tags_json"].as_s?, exp_tags, "row #{i} tags_json")
          end
        ensure
          batch.release
        end
      end
    end
  end

  runner.section("Crystal SBBF Bloom Filters -> DuckDB parquet_metadata + parquet_bloom_probe + Crystal pruning") do
    with_checked_pool do |pool|
      bloom_path = File.join(tmp_dir, "cr_sbbf_bloom.parquet")
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("span_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("payload", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      rg_count = 5
      rg_rows = 200
      batches = Array(Querious::Columnar::RecordBatch).new(rg_count) do |g|
        trace_ids = Array(String).new(rg_rows) do |i|
          if i == 0
            "00000000-0000-0000-0000-000000000000"
          elsif i == rg_rows - 1
            "ffffffff-ffff-ffff-ffff-ffffffffffff"
          else
            "#{g.to_s(16).rjust(8, '0')}-#{i.to_s(16).rjust(4, '0')}-4000-8000-#{(g * 100_000 + i).to_s(16).rjust(12, '0')}"
          end
        end
        span_ids = Array(Int64).new(rg_rows) do |i|
          if i == 0
            0_i64
          elsif i == rg_rows - 1
            1_000_000_000_i64
          else
            (g + 1).to_i64 * 10_000_i64 + i.to_i64
          end
        end
        payloads = Array(String?).new(rg_rows) { |i| i % 20 == 0 ? nil : "payload-rg#{g}-row#{i}" }

        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Utf8ViewArray.from_values(trace_ids, pool: pool),
          Querious::Columnar::Int64Array.from_values(span_ids, pool: pool),
          Querious::Columnar::Utf8ViewArray.from_nullable(payloads, pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      begin
        opts = Querious::IOFormat::Parquet::WriterOptions.new(
          compression: Querious::IOFormat::Parquet::Compression::Snappy,
          row_group_size: rg_rows,
          bloom_filter_columns: ["trace_id", "span_id"],
          bloom_filter_fpp: 0.001,
        )
        File.open(bloom_path, "wb") do |io|
          written = Querious::IOFormat::Parquet::Writer.write_batches(batches, schema, io, pool, opts)
          runner.assert_eq(written, (rg_count * rg_rows).to_i64, "bloom file written rows")
        end
      ensure
        batches.each(&.release)
      end

      esc = sql_escape(bloom_path)

      # 1. Verify parquet_metadata reports bloom_filter_offset & bloom_filter_length on trace_id & span_id only
      meta_rows = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
        SELECT row_group_id, path_in_schema, bloom_filter_offset, bloom_filter_length
        FROM parquet_metadata('#{esc}')
        ORDER BY row_group_id, path_in_schema;
      SQL
      runner.assert_eq(meta_rows.size, rg_count * 3, "parquet_metadata row count")
      meta_rows.each do |mr|
        col_name = mr["path_in_schema"].as_s
        bf_off = mr["bloom_filter_offset"].as_i64?
        bf_len = mr["bloom_filter_length"].as_i64?
        if col_name == "trace_id" || col_name == "span_id"
          runner.assert(!bf_off.nil? && bf_off > 0_i64, "expected bloom_filter_offset > 0 for #{col_name}, got #{bf_off.inspect}")
          runner.assert(!bf_len.nil? && bf_len > 0_i64, "expected bloom_filter_length > 0 for #{col_name}, got #{bf_len.inspect}")
        else
          runner.assert(bf_off.nil?, "expected nil bloom_filter_offset for #{col_name}, got #{bf_off.inspect}")
        end
      end

      # 2. Verify DuckDB parquet_bloom_probe bit-for-bit on string (trace_id) & int64 (span_id)
      target_trace = "00000003-002a-4000-8000-#{(3 * 100_000 + 42).to_s(16).rjust(12, '0')}"
      probe_trace = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
        SELECT row_group_id, bloom_filter_excludes
        FROM parquet_bloom_probe('#{esc}', 'trace_id', '#{target_trace}')
        ORDER BY row_group_id;
      SQL
      runner.assert_eq(probe_trace.size, rg_count, "parquet_bloom_probe trace_id rg count")
      probe_trace.each do |pr|
        rg_id = pr["row_group_id"].as_i64
        excluded = pr["bloom_filter_excludes"].as_bool
        if rg_id == 3_i64
          runner.assert(!excluded, "RG 3 MUST NOT be excluded by trace_id SBBF")
        else
          runner.assert(excluded, "RG #{rg_id} MUST be excluded by trace_id SBBF")
        end
      end

      target_span = 40_042_i64 # lives strictly in RG 3 ((3 + 1) * 10_000 + 42)
      probe_span = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
        SELECT row_group_id, bloom_filter_excludes
        FROM parquet_bloom_probe('#{esc}', 'span_id', #{target_span}::BIGINT)
        ORDER BY row_group_id;
      SQL
      runner.assert_eq(probe_span.size, rg_count, "parquet_bloom_probe span_id rg count")
      probe_span.each do |pr|
        rg_id = pr["row_group_id"].as_i64
        excluded = pr["bloom_filter_excludes"].as_bool
        if rg_id == 3_i64
          runner.assert(!excluded, "RG 3 MUST NOT be excluded by span_id SBBF")
        else
          runner.assert(excluded, "RG #{rg_id} MUST be excluded by span_id SBBF")
        end
      end

      # Absent key must be excluded in all 5 row groups
      probe_absent = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
        SELECT row_group_id, bloom_filter_excludes
        FROM parquet_bloom_probe('#{esc}', 'trace_id', '99999999-dead-beef-cafe-000000000001')
        ORDER BY row_group_id;
      SQL
      runner.assert(probe_absent.all? { |pr| pr["bloom_filter_excludes"].as_bool }, "absent trace_id should be excluded in all 5 RGs")

      # 3. Verify Querious ParquetTable bloom pruning parity + 0 leaks
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      store = Querious::IOStore::LocalObjectStore.new(tmp_dir)
      session.register_table("traces", Querious::IOFormat::Parquet::ParquetTable.new(store, "cr_sbbf_bloom.parquet"))

      q = session.sql("SELECT trace_id, span_id, payload FROM traces WHERE trace_id = '#{target_trace}'")
      plan = session.create_physical_plan(q)
      runner.assert(plan.explain.includes?("bloom_pruned=4"), "Expected bloom_pruned=4 in EXPLAIN:\n#{plan.explain}")
      res = session.collect(q)
      begin
        runner.assert_eq(res.sum(&.row_count), 1, "bloom-pruned query row count")
        runner.assert_eq(res[0]["span_id"].as(Querious::Columnar::Int64Array)[0], target_span, "bloom-pruned span_id")
        runner.assert_eq(res[0]["payload"].as(Querious::Columnar::Utf8ViewArray)[0], "payload-rg3-row42", "bloom-pruned payload")
      ensure
        res.each(&.release)
      end
    end
  end

  puts ""
  puts "--- Direction 2: DuckDB -> querious-parquet ---"

  duckdb_codecs = ["ZSTD", "SNAPPY", "UNCOMPRESSED"]
  duck_rows = 4500

  duckdb_codecs.each do |codec|
    runner.section("DuckDB COPY (#{codec}) -> Crystal ParquetReader + ParquetTable cell-by-cell") do
      duck_pq = File.join(tmp_dir, "duck_#{codec.downcase}.parquet")
      esc = sql_escape(duck_pq)

      run_duckdb(<<-SQL)
        COPY (
          SELECT
            i::BIGINT AS id,
            CASE WHEN i % 7 = 0 THEN NULL ELSE (i * 3 - 200)::INTEGER END AS i32_col,
            CASE WHEN i % 9 = 0 THEN NULL ELSE (i::DOUBLE * 1.5 - 50.25) END AS f64_col,
            CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 2 = 0) END AS bool_col,
            CASE
              WHEN i % 13 = 0 THEN NULL
              WHEN i % 19 = 0 THEN ''
              ELSE ['alpha', 'beta', 'gamma', 'delta'][(i % 4) + 1]
            END AS dict_str,
            CASE WHEN i % 10 = 0 THEN NULL ELSE 'duck-row-' || i::VARCHAR || '-utf8-✓' END AS text_col,
            CASE WHEN i % 15 = 0 THEN NULL ELSE (DATE '2024-01-01' + (i % 60)::INTEGER) END AS day_col,
            CASE WHEN i % 14 = 0 THEN NULL ELSE (TIMESTAMP '2024-06-01 00:00:00' + INTERVAL (i) SECOND) END AS ts_col
          FROM range(0, #{duck_rows}) t(i)
        ) TO '#{esc}' (FORMAT PARQUET, COMPRESSION #{codec}, ROW_GROUP_SIZE 2048);
      SQL

      # Expected ground truth directly from DuckDB JSON
      expected_rows = JSON.parse(run_duckdb(<<-SQL, json_mode: true)).as_a
        SELECT
          id,
          i32_col,
          f64_col,
          bool_col,
          dict_str,
          text_col,
          epoch_ms(day_col::TIMESTAMP) // 86400000 AS day_epoch,
          epoch_us(ts_col) AS ts_us
        FROM read_parquet('#{esc}')
        ORDER BY id;
      SQL
      runner.assert_eq(expected_rows.size, duck_rows, "duckdb expected row count")

      with_checked_pool do |pool|
        # A. Low-level ParquetReader verification
        File.open(duck_pq, "rb") do |io|
          meta = Querious::IOFormat::Parquet::ParquetReader.read_metadata(io)
          runner.assert_eq(meta.num_rows, duck_rows.to_i64, "ParquetReader footer num_rows")
          runner.assert(meta.row_groups.size >= 2, "Expected >= 2 row groups from DuckDB, got #{meta.row_groups.size}")
          schema = meta.to_querious_schema
          scratch = Querious::IOFormat::Parquet::ParquetReader::Scratch.new
          row_offset = 0
          begin
            meta.row_groups.each do |rg|
              cols = Array(Querious::Columnar::ColumnArray).new(schema.size)
              begin
                schema.size.times do |ci|
                  cols << Querious::IOFormat::Parquet::ParquetReader.read_column_chunk(io, rg.columns[ci], schema[ci], pool, scratch)
                end
                rg.num_rows.to_i32.times do |r|
                  exp = expected_rows[row_offset + r]
                  runner.assert_eq(cols[0].as(Querious::Columnar::Int64Array)[r], exp["id"].as_i64, "Reader row #{row_offset + r} id")
                  runner.assert_eq(cols[1].as(Querious::Columnar::Int32Array)[r].try(&.to_i64), exp["i32_col"].as_i64?, "Reader row #{row_offset + r} i32_col")
                  f_act = cols[2].as(Querious::Columnar::Float64Array)[r]
                  f_exp = exp["f64_col"].as_f?
                  if f_exp.nil?
                    runner.assert(f_act.nil?, "Reader row #{row_offset + r} f64_col expected nil")
                  else
                    runner.assert(!f_act.nil? && (f_act - f_exp).abs < 1e-9, "Reader row #{row_offset + r} f64_col: #{f_act} vs #{f_exp}")
                  end
                  runner.assert_eq(cols[3].as(Querious::Columnar::BooleanArray)[r], exp["bool_col"].as_bool?, "Reader row #{row_offset + r} bool_col")
                  runner.assert_eq(cols[4].as(Querious::Columnar::Utf8ViewArray)[r], exp["dict_str"].as_s?, "Reader row #{row_offset + r} dict_str")
                  runner.assert_eq(cols[5].as(Querious::Columnar::Utf8ViewArray)[r], exp["text_col"].as_s?, "Reader row #{row_offset + r} text_col")
                  runner.assert_eq(cols[6].as(Querious::Columnar::Int32Array)[r].try(&.to_i64), exp["day_epoch"].as_i64?, "Reader row #{row_offset + r} day_col")
                  runner.assert_eq(cols[7].as(Querious::Columnar::Int64Array)[r], exp["ts_us"].as_i64?, "Reader row #{row_offset + r} ts_col")
                end
                row_offset += rg.num_rows.to_i32
              ensure
                cols.each(&.release)
              end
            end
          ensure
            scratch.close
          end
          runner.assert_eq(row_offset, duck_rows, "ParquetReader total rows read")
        end

        # B. High-level ParquetTable + SQL verification
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        store = Querious::IOStore::LocalObjectStore.new(tmp_dir)
        tbl = Querious::IOFormat::Parquet::ParquetTable.new(store, "duck_#{codec.downcase}.parquet")
        session.register_table("duck_tbl", tbl)

        batches = session.collect(session.sql("SELECT id, i32_col, dict_str, text_col FROM duck_tbl ORDER BY id"))
        begin
          idx = 0
          batches.each do |b|
            b.row_count.times do |r|
              exp = expected_rows[idx]
              runner.assert_eq(b[0].as(Querious::Columnar::Int64Array)[r], exp["id"].as_i64, "Table row #{idx} id")
              runner.assert_eq(b[1].as(Querious::Columnar::Int32Array)[r].try(&.to_i64), exp["i32_col"].as_i64?, "Table row #{idx} i32_col")
              runner.assert_eq(b[2].as(Querious::Columnar::Utf8ViewArray)[r], exp["dict_str"].as_s?, "Table row #{idx} dict_str")
              runner.assert_eq(b[3].as(Querious::Columnar::Utf8ViewArray)[r], exp["text_col"].as_s?, "Table row #{idx} text_col")
              idx += 1
            end
          end
          runner.assert_eq(idx, duck_rows, "ParquetTable total rows scanned")
        ensure
          batches.each(&.release)
        end
      end
    end
  end

  puts ""
  puts "=== SUMMARY: #{runner.passed} PASSED, #{runner.failed} FAILED ==="
  unless runner.failures.empty?
    puts "Failures:"
    runner.failures.each { |f| puts "  - #{f}" }
  end
ensure
  FileUtils.rm_rf(tmp_dir) if Dir.exists?(tmp_dir)
end

exit(runner.failed == 0 ? 0 : 1)
