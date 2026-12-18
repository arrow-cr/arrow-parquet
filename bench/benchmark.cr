require "json"
require "../src/querious-parquet"

module BenchHarness
  record Result,
    name : String,
    iterations : Int32,
    min_ms : Float64,
    median_ms : Float64,
    p95_ms : Float64,
    ops_per_sec : Float64,
    items_per_sec : Float64,
    unit : String

  def self.run(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    reps : Int32 = 1,
    &block : -> Int64
  ) : Result
    sink = 0_i64
    warmup.times do
      reps.times { sink &+= yield }
    end

    samples = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      reps.times { sink &+= yield }
      elapsed_ms = (Time.instant - t0).total_milliseconds / reps.to_f64
      samples << elapsed_ms
    end

    raise "unreachable" if sink == Int64::MIN

    sorted = samples.sort
    n = sorted.size
    min_ms = sorted.first
    median_ms = n.odd? ? sorted[n // 2] : (sorted[n // 2 - 1] + sorted[n // 2]) / 2.0
    p95_idx = Math.min(n - 1, ((0.95 * n).ceil.to_i - 1).clamp(0, n - 1))
    p95_ms = sorted[p95_idx]
    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    Result.new(name, iterations, min_ms, median_ms, p95_ms, ops_per_sec, items_per_sec, unit)
  end

  private def self.round_ms(v : Float64) : Float64
    v < 0.1 ? v.round(6) : v.round(4)
  end

  def self.emit(shard : String, results : Array(Result), json_mode : Bool) : Nil
    if json_mode
      JSON.build(STDOUT) do |json|
        json.object do
          json.field "shard", shard
          json.field "benchmarks" do
            json.array do
              results.each do |r|
                json.object do
                  json.field "name", r.name
                  json.field "iterations", r.iterations
                  json.field "min_ms", round_ms(r.min_ms)
                  json.field "median_ms", round_ms(r.median_ms)
                  json.field "p95_ms", round_ms(r.p95_ms)
                  json.field "ops_per_sec", r.ops_per_sec.round(2)
                  json.field "items_per_sec", r.items_per_sec.round(2)
                  json.field "unit", r.unit
                end
              end
            end
          end
        end
      end
      STDOUT.puts
    else
      puts "=== #{shard} ==="
      printf "%-30s %5s %10s %10s %10s %12s %16s\n",
        "Benchmark", "Iters", "Min (ms)", "Med (ms)", "P95 (ms)", "Ops/s", "Throughput"
      puts "-" * 99
      results.each do |r|
        printf "%-30s %5d %10.4f %10.4f %10.4f %12.1f %12.1f %s\n",
          r.name, r.iterations, r.min_ms, r.median_ms, r.p95_ms, r.ops_per_sec, r.items_per_sec, r.unit
      end
    end
  end
end

alias C = Querious::Columnar
alias PQ = Querious::IOFormat::Parquet

json_mode = ARGV.includes?("--json")
results = [] of BenchHarness::Result
pool = C::MemoryPool.new

begin
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

  n_rows = 100_000
  num_groups = 10
  rg_rows = n_rows // num_groups

  schema = C::Schema.new([
    C::Field.new("id", C::DataType.int64, nullable: false),
    C::Field.new("ts", C::DataType.timestamp(C::TimeUnit::Nanosecond, "UTC"), nullable: false),
    C::Field.new("duration_ms", C::DataType.float64, nullable: true),
    C::Field.new("status_code", C::DataType.int32, nullable: true),
    C::Field.new("error", C::DataType.boolean, nullable: true),
    C::Field.new("service", C::DataType.utf8_view, nullable: true),
  ])

  services = ["api-gateway", "auth-service", "billing-worker", "checkout-orchestrator", "inventory-db", "search-engine"]
  statuses = [200_i32, 200_i32, 200_i32, 201_i32, 204_i32, 400_i32, 404_i32, 500_i32]

  batches = Array(C::RecordBatch).new(num_groups) do |g|
    base = g * rg_rows
    ids = Array(Int64).new(rg_rows) { |i| (base + i).to_i64 }
    tss = Array(Int64).new(rg_rows) { |i| 1_700_000_000_000_000_000_i64 + (base + i).to_i64 * 1_000_000_i64 }
    durs = Array(Float64?).new(rg_rows) { |i| (i % 25 == 0) ? nil : ((base + i) % 1000).to_f64 * 0.25 }
    codes = Array(Int32?).new(rg_rows) { |i| (i % 50 == 0) ? nil : statuses[(base + i) % statuses.size] }
    errs = Array(Bool?).new(rg_rows) { |i| (i % 40 == 0) ? nil : ((base + i) % 8 == 7) }
    svcs = Array(String?).new(rg_rows) { |i| (i % 30 == 0) ? nil : services[(base + i) % services.size] }

    C::RecordBatch.new(schema, [
      C::Int64Array.from_values(ids, pool: pool).as(C::ColumnArray),
      C::Int64Array.from_values(tss, pool: pool, data_type: schema[1].data_type).as(C::ColumnArray),
      C::Float64Array.from_nullable(durs, pool: pool).as(C::ColumnArray),
      C::Int32Array.from_nullable(codes, pool: pool).as(C::ColumnArray),
      C::BooleanArray.from_nullable(errs, pool: pool).as(C::ColumnArray),
      C::Utf8ViewArray.from_nullable(svcs, pool: pool).as(C::ColumnArray),
    ])
  end

  src_tbl = session.register_batches("src_spans", schema, batches)
  uri = "mem://bench_zstd_100k.parquet"
  opts = PQ::WriterOptions.new(compression: PQ::Compression::Zstd, row_group_size: rg_rows)

  begin
    # 1. parquet_write_zstd_100k
    results << BenchHarness.run("parquet_write_zstd_100k", n_rows.to_i64, "rows/s", warmup: 2, iterations: 8) do
      session.write_parquet(session.table("src_spans"), uri, opts)
    end

    session.register_parquet("pq_spans", uri)

    # 2. parquet_read_zstd_100k (all 6 columns, all 10 row groups)
    results << BenchHarness.run("parquet_read_zstd_100k", n_rows.to_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.table("pq_spans"))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end

    # 3. parquet_read_projected_100k (2 of 6 columns + row-group min/max pruning: 8/10 pruned)
    proj_sql = "SELECT id, duration_ms FROM pq_spans WHERE id >= 80000"
    results << BenchHarness.run("parquet_read_projected_100k", n_rows.to_i64, "rows/s", warmup: 2, iterations: 12) do
      out = session.collect(session.sql(proj_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end
  ensure
    src_tbl.release
  end

  if pool.used_bytes != 0_i64 || pool.live_allocations != 0_i64
    raise "Memory leak detected in querious-parquet benchmark: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
ensure
  pool.trim_cache
end

BenchHarness.emit("querious-parquet", results, json_mode)
