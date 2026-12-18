require "json"
require "../src/querious-connectors"

module ConnectorsBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult

    pool = Querious::Columnar::MemoryPool.new
    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    ])

    regions = ["us-east", "us-west", "eu-west", "ap-south"]
    store = Querious::IOStore::MemoryObjectStore.new

    csv_data = String.build(100_000 * 32) do |io|
      io << "id,region,amount,active\n"
      100_000.times do |i|
        io << i << ',' << regions[i & 3] << ',' << ((i % 1000) * 1.25 + 0.5) << ',' << ((i & 1) == 0 ? "true" : "false") << '\n'
      end
    end
    store.put("events.csv", csv_data.to_slice)

    ndjson_data = String.build(50_000 * 64) do |io|
      50_000.times do |i|
        io << %({"id":) << i
        io << %(,"region":") << regions[i & 3]
        io << %(","amount":) << ((i % 1000) * 1.25 + 0.5)
        io << %(,"active":) << ((i & 1) == 0 ? "true" : "false")
        io << "}\n"
      end
    end
    store.put("events.ndjson", ndjson_data.to_slice)

    env = Querious::RuntimeEnv.new(memory_pool: pool)

    # 1. Read & parse 100k rows via CSV reader
    csv_table = Querious::IOFormat::CsvTable.new(
      store,
      "events.csv",
      schema: schema,
      options: Querious::IOFormat::CsvOptions.new(has_header: true, batch_size: 8_192),
    )
    csv_plan = csv_table.scan(nil, [] of Querious::LogicalExpr, nil)

    results << measure("csv_read_100k_rows", 100_000_i64, "rows/s", warmup: 2, iterations: 8) do
      stream = csv_plan.execute(0, Querious::TaskContext.new(env))
      total_rows = 0_i64
      begin
        loop do
          msg = stream.next_message
          break if msg.is_a?(Querious::EndOfStream)
          if msg.is_a?(Querious::Columnar::RecordBatch)
            total_rows += msg.row_count
            msg.release
          end
        end
      ensure
        stream.close
      end
      raise "Unexpected CSV row count: #{total_rows}" unless total_rows == 100_000_i64
    end

    # 2. Read & parse 50k NDJSON rows via NdjsonTable reader
    ndjson_table = Querious::Connectors::NdjsonTable.new(
      store,
      "events.ndjson",
      schema: schema,
      batch_size: 8_192,
    )
    ndjson_plan = ndjson_table.scan(nil, [] of Querious::LogicalExpr, nil)

    results << measure("json_ndjson_read_50k_rows", 50_000_i64, "rows/s", warmup: 2, iterations: 8) do
      stream = ndjson_plan.execute(0, Querious::TaskContext.new(env))
      total_rows = 0_i64
      begin
        loop do
          msg = stream.next_message
          break if msg.is_a?(Querious::EndOfStream)
          if msg.is_a?(Querious::Columnar::RecordBatch)
            total_rows += msg.row_count
            msg.release
          end
        end
      ensure
        stream.close
      end
      raise "Unexpected NDJSON row count: #{total_rows}" unless total_rows == 50_000_i64
    end

    report = BenchReport.new("querious-connectors", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

ConnectorsBench.run
