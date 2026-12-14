require "http/server"
require "./spec_helper"

describe "Querious Ecosystem Streaming Connectors & CDC" do
  describe "NDJSON Connector (NdjsonCodec, NdjsonTable, NdjsonSink)" do
    it "infers schema, parses all types + NULLs, and round-trips through Session#sql and NdjsonSink" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        sample_ndjson = <<-NDJSON
          {"id": 1, "name": "alice", "score": 10, "active": true, "note": "first"}
          {"id": 2, "name": "bob", "score": 25.5, "active": false, "note": null}
          {"id": 3, "name": "carol", "score": 30, "active": true}
          NDJSON
        store.put("events.ndjson", sample_ndjson.to_slice)

        # Schema inference widens Int64 + Float64 -> Float64 and preserves order
        inferred = Querious::Connectors::NdjsonCodec.infer_schema(sample_ndjson.lines)
        inferred.fields.map(&.name).should eq(["id", "name", "score", "active", "note"])
        inferred[0].data_type.should eq(Querious::Columnar::DataType.int64)
        inferred[1].data_type.should eq(Querious::Columnar::DataType.utf8_view)
        inferred[2].data_type.should eq(Querious::Columnar::DataType.float64)
        inferred[3].data_type.should eq(Querious::Columnar::DataType.boolean)
        inferred[4].data_type.should eq(Querious::Columnar::DataType.utf8_view)

        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        tbl = Querious::Connectors::NdjsonTable.new(store, "events.ndjson", batch_size: 2)
        session.register_table("events", tbl)

        # Projection pushdown + filter + sort via SQL
        plan = session.sql("SELECT name, score, note FROM events WHERE active = true ORDER BY score")
        session.create_physical_plan(plan).explain.should contain("projection=[")
        written = Querious::Connectors::NdjsonSink.write_stream(session.execute_stream(plan), store, "out.ndjson")
        written.should eq(2_i64)

        out_lines = String.new(store.get("out.ndjson")).lines
        out_lines.size.should eq(2)
        JSON.parse(out_lines[0]).should eq(JSON.parse(%({"name":"alice","score":10.0,"note":"first"})))
        JSON.parse(out_lines[1]).should eq(JSON.parse(%({"name":"carol","score":30.0,"note":null})))

        # Verify all integer/unsigned/float/timestamp types round-trip cleanly
        full_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("i8", Querious::Columnar::DataType.int8),
          Querious::Columnar::Field.new("i16", Querious::Columnar::DataType.int16),
          Querious::Columnar::Field.new("i32", Querious::Columnar::DataType.int32),
          Querious::Columnar::Field.new("i64", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("u8", Querious::Columnar::DataType.uint8),
          Querious::Columnar::Field.new("u16", Querious::Columnar::DataType.uint16),
          Querious::Columnar::Field.new("u32", Querious::Columnar::DataType.uint32),
          Querious::Columnar::Field.new("u64", Querious::Columnar::DataType.uint64),
          Querious::Columnar::Field.new("f32", Querious::Columnar::DataType.float32),
          Querious::Columnar::Field.new("f64", Querious::Columnar::DataType.float64),
          Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean),
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Millisecond)),
          Querious::Columnar::Field.new("text", Querious::Columnar::DataType.utf8_view),
        ])
        typed_lines = [
          %({"i8":-5,"i16":-300,"i32":-70000,"i64":-9000000000,"u8":200,"u16":60000,"u32":3000000000,"u64":5000000000,"f32":1.5,"f64":2.25,"flag":true,"ts":1700000000000,"text":"hello"}),
          %({"i8":null,"u64":null,"text":"with-nulls"}),
        ]
        batch = Querious::Connectors::NdjsonCodec.parse_lines(typed_lines, full_schema, pool)
        begin
          batch.row_count.should eq(2)
          batch["i8"].as(Querious::Columnar::Int8Array)[0].should eq(-5_i8)
          batch["i8"].as(Querious::Columnar::Int8Array)[1].should be_nil
          batch["u64"].as(Querious::Columnar::UInt64Array)[0].should eq(5_000_000_000_u64)
          batch["u64"].as(Querious::Columnar::UInt64Array)[1].should be_nil
          batch["ts"].as(Querious::Columnar::Int64Array)[0].should eq(1_700_000_000_000_i64)
          batch["f32"].as(Querious::Columnar::Float32Array)[0].should eq(1.5_f32)

          serialized = String.build { |io| Querious::Connectors::NdjsonCodec.write_batch(io, batch) }
          serialized.lines.size.should eq(2)
          JSON.parse(serialized.lines[0])["u64"].as_i64.should eq(5_000_000_000_i64)
          JSON.parse(serialized.lines[1])["i8"].raw.should be_nil
        ensure
          batch.release
        end
      end
    end

    it "tails newly appended NDJSON lines from a local file with tail: true" do
      with_checked_pool do |pool|
        tmp_path = File.tempname("querious_tail", ".ndjson")
        begin
          File.write(tmp_path, %({"id":1,"val":"a"}\n))
          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
            Querious::Columnar::Field.new("val", Querious::Columnar::DataType.utf8_view),
          ])

          store = Querious::IOStore::LocalObjectStore.new
          tbl = Querious::Connectors::NdjsonTable.new(
            store,
            tmp_path,
            schema: schema,
            batch_size: 2,
            tail: true,
            poll_interval: 10.milliseconds,
          )
          tbl.boundedness.should eq(Querious::Boundedness::Unbounded)

          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("tail_events", tbl)

          spawn do
            sleep 25.milliseconds
            File.open(tmp_path, "a") do |f|
              f.puts %({"id":2,"val":"b"})
              f.puts %({"id":3,"val":"c"})
              f.flush
            end
          end

          batches = session.collect(session.sql("SELECT id, val FROM tail_events LIMIT 3"))
          ids = [] of Int64
          vals = [] of String
          begin
            batches.each do |b|
              id_col = b["id"].as(Querious::Columnar::Int64Array)
              val_col = b["val"].as(Querious::Columnar::Utf8ViewArray)
              b.row_count.times do |i|
                ids << id_col[i].not_nil!
                vals << val_col[i].not_nil!
              end
            end
          ensure
            batches.each(&.release)
          end

          ids.should eq([1_i64, 2_i64, 3_i64])
          vals.should eq(["a", "b", "c"])
        ensure
          File.delete(tmp_path) if File.exists?(tmp_path)
        end
      end
    end
  end

  describe "Debezium CDC Connector (DebeziumCdcDecoder & CdcStreamTable)" do
    orders_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
    ])

    it "decodes direct and payload-enveloped Debezium c/r/u/d events into ChangelogOp batches" do
      with_checked_pool do |pool|
        events = [
          %({"op":"r","before":null,"after":{"id":1,"region":"east","amount":10.0},"ts_ms":1000}),
          %({"schema":{"type":"struct"},"payload":{"op":"c","before":null,"after":{"id":2,"region":"west","amount":20.0},"ts_ms":1001}}),
          %({"op":"u","before":{"id":1,"region":"east","amount":10.0},"after":{"id":1,"region":"east","amount":35.0},"ts_ms":1002}),
          %({"op":"d","before":{"id":2,"region":"west","amount":20.0},"after":null,"ts_ms":1003}),
        ]

        batch = Querious::Connectors::DebeziumCdcDecoder.decode_events(events, orders_schema, pool)
        begin
          batch.changelog?.should be_true
          batch.row_count.should eq(5) # r(1) + c(1) + u(2) + d(1)
          ops = batch.ops.not_nil!
          ops_list = Array(Querious::ChangelogOp).new(batch.row_count) { |i| Querious::ChangelogOp.from_value(ops.raw_value(i)) }
          ops_list.should eq([
            Querious::ChangelogOp::Insert,
            Querious::ChangelogOp::Insert,
            Querious::ChangelogOp::UpdateBefore,
            Querious::ChangelogOp::UpdateAfter,
            Querious::ChangelogOp::Delete,
          ])
          batch["amount"].as(Querious::Columnar::Float64Array).to_a.should eq([10.0, 20.0, 10.0, 35.0, 20.0])
        ensure
          batch.release
        end
      end
    end

    it "drives SQL GROUP BY EMIT CHANGES and MaterializedView live on Debezium inserts, updates, and deletes" do
      with_checked_pool do |pool|
        ctx = Fiber::ExecutionContext::Parallel.new("cdc-mv-spec", maximum: 2)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

        cdc_ch = Channel(String).new(8)
        session.register_table("cdc_orders", Querious::Connectors::CdcStreamTable.new(orders_schema, cdc_ch))

        ctx.spawn do
          # Insert order 1 (east, 10.0) & order 2 (west, 50.0)
          cdc_ch.send(%({"op":"c","before":null,"after":{"id":1,"region":"east","amount":10.0},"ts_ms":100}))
          cdc_ch.send(%({"payload":{"op":"c","before":null,"after":{"id":2,"region":"west","amount":50.0},"ts_ms":101}}))
          # Insert order 3 (east, 25.0) -> east total = 35.0
          cdc_ch.send(%({"op":"c","before":null,"after":{"id":3,"region":"east","amount":25.0},"ts_ms":102}))
          # Update order 1 from (east, 10.0) -> (east, 40.0) -> east total = 65.0
          cdc_ch.send(%({"op":"u","before":{"id":1,"region":"east","amount":10.0},"after":{"id":1,"region":"east","amount":40.0},"ts_ms":103}))
          # Update order 2 moving region west -> east (amount 50.0 -> 50.0) -> west empty, east total = 115.0!
          cdc_ch.send(%({"op":"u","before":{"id":2,"region":"west","amount":50.0},"after":{"id":2,"region":"east","amount":50.0},"ts_ms":104}))
          # Delete order 3 (east, 25.0) -> east total = 90.0, count = 2
          cdc_ch.send(%({"op":"d","before":{"id":3,"region":"east","amount":25.0},"after":null,"ts_ms":105}))
          cdc_ch.close
        end

        sql = <<-SQL
          SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
          FROM cdc_orders
          GROUP BY region
          EMIT CHANGES
        SQL

        stream = session.execute_stream(session.sql(sql))
        mv = Querious::MaterializedView.new(stream.schema)
        mv.consume(stream)

        # Final exact state: west was retracted completely; east has id=1 (40.0) + id=2 (50.0) = 90.0, cnt = 2
        mv.row_count.should eq(1_i64)
        mv.rows.should eq([
          {"region" => "east", "total" => 90.0, "cnt" => 2_i64},
        ])
      end
    end

    it "supports bounded CDC replay mode into SQL EMIT CHANGES and MaterializedView" do
      with_checked_pool do |pool|
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        replay_events = [
          %({"op":"r","before":null,"after":{"id":1,"region":"north","amount":15.0}}),
          %({"op":"c","before":null,"after":{"id":2,"region":"north","amount":25.0}}),
          %({"op":"u","before":{"id":1,"region":"north","amount":15.0},"after":{"id":1,"region":"north","amount":5.0}}),
        ]
        tbl = Querious::Connectors::CdcStreamTable.new(orders_schema, replay_events, batch_size: 2)
        tbl.boundedness.should eq(Querious::Boundedness::Bounded)
        session.register_table("replay_orders", tbl)

        stream = session.execute_stream(
          session.sql("SELECT region, SUM(amount) AS total FROM replay_orders GROUP BY region EMIT CHANGES")
        )
        mv = Querious::MaterializedView.new(stream.schema)
        mv.consume(stream)

        mv.rows.should eq([{"region" => "north", "total" => 30.0}])
      end
    end
  end

  describe "Streaming Network Transports (SSE, WebSocket)" do
    tick_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("symbol", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
    ])

    it "streams Server-Sent Events (SSE) from an HTTP::Server into a SQL LIMIT query with clean early cancellation" do
      with_checked_pool do |pool|
        server = HTTP::Server.new do |ctx|
          ctx.response.content_type = "text/event-stream"
          ctx.response.headers["Cache-Control"] = "no-cache"
          ctx.response.flush
          begin
            # Send heartbeat comments, filtered events, multi-line data, and an infinite stream
            ctx.response.print(": heartbeat\n\n")
            ctx.response.print("event: ignored\ndata: {\"seq\":999,\"symbol\":\"SKIP\",\"price\":0.0}\n\n")
            ctx.response.flush

            1_i64.upto(100_i64) do |i|
              ctx.response.print("event: tick\n")
              ctx.response.print("id: #{i}\n")
              ctx.response.print("data: {\n")
              ctx.response.print("data:   \"seq\": #{i},\n")
              ctx.response.print("data:   \"symbol\": \"BTC\",\n")
              ctx.response.print("data:   \"price\": #{100.0 + i}\n")
              ctx.response.print("data: }\n\n")
              ctx.response.flush
              sleep 2.milliseconds
            end
          rescue IO::Error
            # Client cancelled early on LIMIT — expected!
          end
        end

        address = server.bind_tcp("127.0.0.1", 0)
        spawn { server.listen }
        Fiber.yield

        begin
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          sse_table = Querious::Connectors::SseSourceTable.new(
            "http://127.0.0.1:#{address.port}/events",
            tick_schema,
            event_filter: "tick",
          )
          sse_table.boundedness.should eq(Querious::Boundedness::Unbounded)
          session.register_table("sse_ticks", sse_table)

          batches = session.collect(session.sql("SELECT seq, price FROM sse_ticks LIMIT 5"))
          seqs = [] of Int64
          prices = [] of Float64
          begin
            batches.each do |b|
              b.column_count.should eq(2) # projection pushdown verified
              s_col = b["seq"].as(Querious::Columnar::Int64Array)
              p_col = b["price"].as(Querious::Columnar::Float64Array)
              b.row_count.times do |i|
                seqs << s_col[i].not_nil!
                prices << p_col[i].not_nil!
              end
            end
          ensure
            batches.each(&.release)
          end

          seqs.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
          prices.should eq([101.0, 102.0, 103.0, 104.0, 105.0])
        ensure
          server.close
        end
      end
    end

    it "streams WebSocket JSON frames from an HTTP::WebSocketHandler into a SQL LIMIT query" do
      with_checked_pool do |pool|
        ws_handler = HTTP::WebSocketHandler.new do |ws, _ctx|
          spawn do
            begin
              1_i64.upto(50_i64) do |i|
                break if ws.closed?
                ws.send(%({"seq":#{i},"symbol":"ETH","price":#{2000.0 + i}}))
                sleep 2.milliseconds
              end
            rescue IO::Error
              # Client closed early on LIMIT
            ensure
              ws.close rescue nil
            end
          end
        end

        server = HTTP::Server.new([ws_handler])
        address = server.bind_tcp("127.0.0.1", 0)
        spawn { server.listen }
        Fiber.yield

        begin
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          ws_table = Querious::Connectors::WebSocketSourceTable.new(
            "ws://127.0.0.1:#{address.port}/ws",
            tick_schema,
          )
          ws_table.boundedness.should eq(Querious::Boundedness::Unbounded)
          session.register_table("ws_ticks", ws_table)

          batches = session.collect(session.sql("SELECT symbol, price FROM ws_ticks LIMIT 4"))
          symbols = [] of String
          prices = [] of Float64
          begin
            batches.each do |b|
              b.column_count.should eq(2)
              sym = b["symbol"].as(Querious::Columnar::Utf8ViewArray)
              prc = b["price"].as(Querious::Columnar::Float64Array)
              b.row_count.times do |i|
                symbols << sym[i].not_nil!
                prices << prc[i].not_nil!
              end
            end
          ensure
            batches.each(&.release)
          end

          symbols.should eq(["ETH", "ETH", "ETH", "ETH"])
          prices.should eq([2001.0, 2002.0, 2003.0, 2004.0])
        ensure
          server.close
        end
      end
    end
  end
end
