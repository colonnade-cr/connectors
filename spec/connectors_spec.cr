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

    it "reconnects SSE streams automatically with Last-Event-ID after server disconnect" do
      with_checked_pool do |pool|
        received_last_ids = [] of String?
        server = HTTP::Server.new do |ctx|
          last_id = ctx.request.headers["Last-Event-ID"]?
          received_last_ids << last_id
          ctx.response.content_type = "text/event-stream"
          ctx.response.headers["Cache-Control"] = "no-cache"
          ctx.response.flush
          start_seq = last_id ? last_id.to_i64 + 1 : 1_i64
          # Emit 2 events per connection, then close to force client reconnect
          start_seq.upto(start_seq + 1) do |i|
            ctx.response.print(": keepalive\n")
            ctx.response.print("id: #{i}\n")
            ctx.response.print("retry: 10\n")
            ctx.response.print("data: {\"seq\":#{i},\"symbol\":\"SOL\",\"price\":#{50.0 + i}}\n\n")
            ctx.response.flush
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
            reconnect: true,
            max_reconnects: 4,
            reconnect_delay: 10.milliseconds,
          )
          session.register_table("sse_reconnect", sse_table)

          batches = session.collect(session.sql("SELECT seq, price FROM sse_reconnect LIMIT 5"))
          seqs = [] of Int64
          begin
            batches.each do |b|
              s_col = b["seq"].as(Querious::Columnar::Int64Array)
              b.row_count.times { |i| seqs << s_col[i].not_nil! }
            end
          ensure
            batches.each(&.release)
          end

          seqs.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
          received_last_ids.should eq([nil, "2", "4"])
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

  describe "Hardened RFC-4180 CSV Connector & Transparent Compression" do
    it "parses multiline quoted fields, distinguishes quoted empty string from NULL, and rejects trailing junk after closing quote" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        csv_text = "id,note,tag\n" \
                   "1,\"line one\nline two\",\"\"\n" \
                   "2,\"she said \"\"hi\"\"\nnext line\",\n" \
                   "3,\"plain\",ok\n"
        store.put("notes.csv", csv_text.to_slice)

        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        tbl = Querious::IOFormat::CsvTable.new(store, "notes.csv")
        session.register_table("notes", tbl)

        out = session.collect(session.sql("SELECT id, note, tag FROM notes ORDER BY id"))
        begin
          out.size.should eq(1)
          b = out[0]
          b["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
          b["note"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["line one\nline two", "she said \"hi\"\nnext line", "plain"])
          # Row 0: quoted `""` => valid empty string ""; Row 1: unquoted empty => NULL!
          tags = b["tag"].as(Querious::Columnar::Utf8ViewArray)
          tags.null?(0).should be_false
          tags[0].should eq("")
          tags.null?(1).should be_true
          tags[2].should eq("ok")
        ensure
          out.each(&.release)
        end

        # Also verify streaming file (non-IO::Memory) multiline quoted fields via LocalObjectStore
        tmp = File.tempname("querious_ml", ".csv")
        begin
          File.write(tmp, csv_text)
          local_store = Querious::IOStore::LocalObjectStore.new
          ltbl = Querious::IOFormat::CsvTable.new(local_store, tmp)
          session.register_table("local_notes", ltbl)
          lout = session.collect(session.sql("SELECT id, note, tag FROM local_notes ORDER BY id"))
          begin
            lout[0]["note"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["line one\nline two", "she said \"hi\"\nnext line", "plain"])
            lout[0]["tag"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["", nil, "ok"])
          ensure
            lout.each(&.release)
          end
        ensure
          File.delete(tmp) if File.exists?(tmp)
        end

        # Trailing non-whitespace after closing quote before delimiter must raise Error
        store.put("bad_quote.csv", "a,b\n\"hello\"junk,1\n".to_slice)
        bad_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("a", Querious::Columnar::DataType.utf8_view),
          Querious::Columnar::Field.new("b", Querious::Columnar::DataType.int64),
        ])
        bad_tbl = Querious::IOFormat::CsvTable.new(store, "bad_quote.csv", schema: bad_schema)
        session.register_table("bad_quote", bad_tbl)
        expect_raises(Querious::Error, /trailing character/) do
          session.collect(session.sql("SELECT * FROM bad_quote"))
        end
      end
    end

    it "supports quote_char, escape_char, comment_char, null_values, skip_rows, malformed_mode::Skip, and all numeric/temporal CSV types" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        custom_csv = <<-CSV
          METADATA LINE 1
          # leading comment
          id;label;val
          # mid comment
          1;'it\\'s ok';10
          2;'bad'junk;20
          3;NA;not_an_int
          4;NULL;40
          CSV
        store.put("custom.csv", custom_csv.to_slice)

        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view),
          Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64),
        ])
        opts = Querious::IOFormat::CsvOptions.new(
          has_header: true,
          delimiter: ';',
          quote_char: '\'',
          escape_char: '\\',
          comment_char: '#',
          null_values: ["NA", "NULL"],
          skip_rows: 1,
          malformed_mode: Querious::IOFormat::CsvMalformedMode::Skip,
        )
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("custom", Querious::IOFormat::CsvTable.new(store, "custom.csv", schema: schema, options: opts))

        out = session.collect(session.sql("SELECT id, label, val FROM custom ORDER BY id"))
        begin
          out[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 4_i64])
          out[0]["label"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["it's ok", nil])
          out[0]["val"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 40_i64])
        ensure
          out.each(&.release)
        end

        # Full numeric & temporal CSV type coverage (Int8/16, UInt8..64, Float32, Date32, Timestamp, Duration)
        typed_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("i8", Querious::Columnar::DataType.int8),
          Querious::Columnar::Field.new("i16", Querious::Columnar::DataType.int16),
          Querious::Columnar::Field.new("u8", Querious::Columnar::DataType.uint8),
          Querious::Columnar::Field.new("u16", Querious::Columnar::DataType.uint16),
          Querious::Columnar::Field.new("u32", Querious::Columnar::DataType.uint32),
          Querious::Columnar::Field.new("u64", Querious::Columnar::DataType.uint64),
          Querious::Columnar::Field.new("f32", Querious::Columnar::DataType.float32),
          Querious::Columnar::Field.new("dt", Querious::Columnar::DataType.date32),
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Millisecond)),
          Querious::Columnar::Field.new("dur", Querious::Columnar::DataType.duration(Querious::Columnar::TimeUnit::Millisecond)),
        ])
        typed_csv = "i8,i16,u8,u16,u32,u64,f32,dt,ts,dur\n" \
                    "-7,-300,200,60000,3000000000,9000000000,1.25,2024-05-01,2024-05-01T12:30:00.500Z,250ms\n" \
                    ",,,,,,,,,\n"
        store.put("typed.csv", typed_csv.to_slice)
        session.register_table("typed_csv", Querious::IOFormat::CsvTable.new(store, "typed.csv", schema: typed_schema))

        tout = session.collect(session.sql("SELECT * FROM typed_csv"))
        begin
          b = tout[0]
          b.row_count.should eq(2)
          b["i8"].as(Querious::Columnar::Int8Array).to_a.should eq([-7_i8, nil])
          b["i16"].as(Querious::Columnar::Int16Array).to_a.should eq([-300_i16, nil])
          b["u8"].as(Querious::Columnar::UInt8Array).to_a.should eq([200_u8, nil])
          b["u16"].as(Querious::Columnar::UInt16Array).to_a.should eq([60000_u16, nil])
          b["u32"].as(Querious::Columnar::UInt32Array).to_a.should eq([3_000_000_000_u32, nil])
          b["u64"].as(Querious::Columnar::UInt64Array).to_a.should eq([9_000_000_000_u64, nil])
          b["f32"].as(Querious::Columnar::Float32Array).to_a.should eq([1.25_f32, nil])
          expected_days = Querious::Connectors::FastParse.civil_to_days(2024, 5, 1)
          b["dt"].as(Querious::Columnar::Int32Array).to_a.should eq([expected_days, nil])
          expected_ts = Time.parse_rfc3339("2024-05-01T12:30:00.500Z").to_unix_ms.to_i64
          b["ts"].as(Querious::Columnar::Int64Array).to_a.should eq([expected_ts, nil])
          b["dur"].as(Querious::Columnar::Int64Array).to_a.should eq([250_i64, nil])
        ensure
          tout.each(&.release)
        end
      end
    end

    it "transparently compresses and decompresses Gzip (.gz) and Zstd (.zst) CSV & NDJSON files" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("msg", Querious::Columnar::DataType.utf8_view, nullable: true),
        ])
        batch = Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_nullable(["alpha", "", nil], pool: pool),
        ] of Querious::Columnar::ColumnArray)
        src = session.register_batches("src", schema, [batch])

        begin
          [{"gz", ".gz"}, {"zst", ".zst"}].each do |tag, ext|
            # CSV write + auto-detected read
            csv_path = "data#{ext == ".gz" ? ".csv.gz" : ".csv.zst"}"
            Querious::IOFormat::CsvWriter.write_file(session.execute_stream(session.sql("SELECT * FROM src")), store, csv_path)
            csv_tbl = Querious::IOFormat::CsvTable.new(store, csv_path)
            session.register_table("c_#{tag}", csv_tbl)
            cout = session.collect(session.sql("SELECT id, msg FROM c_#{tag} ORDER BY id"))
            begin
              cout[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
              cout[0]["msg"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", "", nil])
            ensure
              cout.each(&.release)
            end

            # NDJSON write + auto-detected read
            json_path = "data#{ext == ".gz" ? ".ndjson.gz" : ".ndjson.zst"}"
            Querious::Connectors::NdjsonSink.write_stream(session.execute_stream(session.sql("SELECT * FROM src")), store, json_path)
            json_tbl = Querious::Connectors::NdjsonTable.new(store, json_path)
            session.register_table("j_#{tag}", json_tbl)
            jout = session.collect(session.sql("SELECT id, msg FROM j_#{tag} ORDER BY id"))
            begin
              jout[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
              jout[0]["msg"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", "", nil])
            ensure
              jout.each(&.release)
            end
          end
        ensure
          src.release
        end
      end
    end
  end

  describe "Expanded NDJSON (Nested Struct/List, JSON Arrays, Multiline, Error Limit, ISO-8601, ConstantArray)" do
    it "decodes and encodes nested StructArray & ListArray, formats Timestamp/Date32 as ISO-8601, and unwraps ConstantArray in write_row" do
      with_checked_pool do |pool|
        user_dt = Querious::Columnar::DataType.struct_type([
          {"name", Querious::Columnar::DataType.utf8_view},
          {"age", Querious::Columnar::DataType.int64},
        ])
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("dt", Querious::Columnar::DataType.date32),
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Millisecond)),
          Querious::Columnar::Field.new("tags", Querious::Columnar::DataType.list(Querious::Columnar::DataType.utf8_view)),
          Querious::Columnar::Field.new("user", user_dt),
        ])

        lines = [
          %({"id":1,"dt":"2024-05-01","ts":"2024-05-01T12:00:00.250Z","tags":["a","b"],"user":{"name":"alice","age":30}}),
          %({"id":2,"dt":"2024-05-02","ts":"2024-05-02T00:00:00Z","tags":null,"user":null}),
        ]

        batch = Querious::Connectors::NdjsonCodec.parse_lines(lines, schema, pool)
        begin
          batch.row_count.should eq(2)
          tags = batch["tags"].as(Querious::Columnar::ListArray)
          tags.null?(0).should be_false
          tags.null?(1).should be_true
          s0 = tags.list_slice(0).as(Querious::Columnar::Utf8ViewArray)
          s0.to_a.should eq(["a", "b"])
          s0.release

          u = batch["user"].as(Querious::Columnar::StructArray)
          u.null?(0).should be_false
          u.null?(1).should be_true
          u.child("name").as(Querious::Columnar::Utf8ViewArray)[0].should eq("alice")
          u.child("age").as(Querious::Columnar::Int64Array)[0].should eq(30_i64)

          # Round-trip encode via write_batch (verifying nested JSON + ISO-8601 Timestamp/Date32)
          encoded = String.build { |io| Querious::Connectors::NdjsonCodec.write_batch(io, batch) }
          out_lines = encoded.lines
          out_lines.size.should eq(2)
          j0 = JSON.parse(out_lines[0])
          j0["dt"].as_s.should eq("2024-05-01")
          j0["ts"].as_s.should eq("2024-05-01T12:00:00.25Z")
          j0["tags"].as_a.map(&.as_s).should eq(["a", "b"])
          j0["user"]["name"].as_s.should eq("alice")
          j0["user"]["age"].as_i64.should eq(30_i64)
          j1 = JSON.parse(out_lines[1])
          j1["tags"].raw.should be_nil
          j1["user"].raw.should be_nil

          # Verify write_row unwraps ConstantArray cleanly!
          const_schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("env", Querious::Columnar::DataType.utf8_view),
            Querious::Columnar::Field.new("n", Querious::Columnar::DataType.int64),
          ])
          unit_str = Querious::Columnar::Utf8ViewArray.from_values(["prod"], pool: pool)
          const_batch = Querious::Columnar::RecordBatch.new(const_schema, [
            Querious::Columnar::ConstantArray.new(unit_str, 3).as(Querious::Columnar::ColumnArray),
            Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool).as(Querious::Columnar::ColumnArray),
          ])
          begin
            row2 = Querious::Connectors::NdjsonCodec.row_to_json(const_batch, 2)
            JSON.parse(row2).should eq(JSON.parse(%({"env":"prod","n":30})))
          ensure
            const_batch.release
          end
        ensure
          batch.release
        end
      end
    end

    it "reads top-level JSON arrays ([...]), pretty-printed multiline JSON, and enforces on_error: :skip / max_errors" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

        # 1. Top-level JSON array (auto-detected without multiline flag)
        json_arr = <<-JSON
          [
            {"id": 1, "name": "alpha"},
            {"id": 2, "name": "beta"},
            {"id": 3, "name": "gamma"}
          ]
          JSON
        store.put("items.json", json_arr.to_slice)
        session.register_table("arr_tbl", Querious::Connectors::NdjsonTable.new(store, "items.json"))
        out1 = session.collect(session.sql("SELECT id, name FROM arr_tbl ORDER BY id"))
        begin
          out1[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
          out1[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", "beta", "gamma"])
        ensure
          out1.each(&.release)
        end

        # 2. Pretty-printed multiline JSON objects with multiline: true
        pretty = <<-JSON
          {
            "id": 10,
            "name": "first"
          }
          {
            "id": 20,
            "name": "second"
          }
          JSON
        store.put("pretty.json", pretty.to_slice)
        session.register_table("pretty_tbl", Querious::Connectors::NdjsonTable.new(store, "pretty.json", multiline: true))
        out2 = session.collect(session.sql("SELECT id, name FROM pretty_tbl ORDER BY id"))
        begin
          out2[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64])
          out2[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["first", "second"])
        ensure
          out2.each(&.release)
        end

        # 3. Malformed rows: on_error: :skip with max_errors limit
        bad_ndjson = <<-NDJSON
          {"id": 1, "name": "ok1"}
          {BROKEN JSON
          {"id": "not_an_int", "name": "bad_cast"}
          {"id": 2, "name": "ok2"}
          NDJSON
        store.put("dirty.ndjson", bad_ndjson.to_slice)
        sch = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view),
        ])

        # With max_errors: 2 -> succeeds and yields the 2 valid rows
        session.register_table("dirty_ok", Querious::Connectors::NdjsonTable.new(store, "dirty.ndjson", schema: sch, on_error: :skip, max_errors: 2_i64))
        out3 = session.collect(session.sql("SELECT id, name FROM dirty_ok ORDER BY id"))
        begin
          out3[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64])
          out3[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["ok1", "ok2"])
        ensure
          out3.each(&.release)
        end

        # With max_errors: 1 -> exceeds error limit and raises cleanly with zero leaks
        session.register_table("dirty_fail", Querious::Connectors::NdjsonTable.new(store, "dirty.ndjson", schema: sch, on_error: :skip, max_errors: 1_i64))
        expect_raises(Exception) do
          session.collect(session.sql("SELECT id, name FROM dirty_fail"))
        end
      end
    end
  end

  describe "ListingTable (Multi-File Glob Discovery, Hive Partitioning & Parallel Scanning)" do
    it "discovers partitioned CSV.gz and NDJSON.zst files, prunes Hive partitions, and scans in parallel" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.object_stores.register("lake", store)

        # Write 4 Hive-partitioned compressed CSV files across 2 regions x 2 dates
        [
          {"us-east", "2024-05-01", "id,amount\n1,10.0\n2,20.0\n"},
          {"us-east", "2024-05-02", "id,amount\n3,30.0\n"},
          {"eu-west", "2024-05-01", "id,amount\n4,40.0\n"},
          {"eu-west", "2024-05-02", "id,amount\n5,50.0\n6,60.0\n"},
        ].each do |region, dt, body|
          path = "sales/region=#{region}/dt=#{dt}/part-0.csv.gz"
          store.open_write(path) do |io|
            Querious::Connectors::CompressionIO.with_writer(io, path) { |w| w << body }
          end
        end
        # Unrelated file that glob should ignore
        store.put("sales/README.txt", "ignore me".to_slice)

        lt = session.register_listing("sales_lake", "lake://sales/**/*.csv.gz")
        lt.files.size.should eq(4)
        lt.schema.column_names.should eq(["id", "amount", "region", "dt"])

        # Partition pruning on `region = 'us-east'` must only scan 2 of 4 files!
        q_pruned = session.sql("SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales_lake WHERE region = 'us-east' GROUP BY region")
        phys_pruned = session.create_physical_plan(q_pruned)
        phys_pruned.explain.should contain("files=2/4")
        out_p = session.collect(q_pruned)
        begin
          out_p[0]["region"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("us-east")
          out_p[0]["total"].as(Querious::Columnar::Float64Array)[0].should eq(60.0)
          out_p[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
        ensure
          out_p.each(&.release)
        end

        # Multi-partition parallel scan over all 4 files!
        par_session = Querious::Session.new(Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4))
        par_session.register_table("sales_par", lt)
        q_par = par_session.sql("SELECT region, SUM(amount) AS total FROM sales_par GROUP BY region ORDER BY region")
        par_phys = par_session.create_physical_plan(q_par)
        par_phys.explain.should contain("partitions=4")
        out_par = par_session.collect(q_par)
        begin
          rows = [] of {String, Float64}
          out_par.each do |b|
            r_col = b["region"].as(Querious::Columnar::Utf8ViewArray)
            t_col = b["total"].as(Querious::Columnar::Float64Array)
            b.row_count.times { |i| rows << {r_col[i].not_nil!, t_col[i].not_nil!} }
          end
          rows.should eq([{"eu-west", 150.0}, {"us-east", 60.0}])
        ensure
          out_par.each(&.release)
        end

        # Also test ListingTable over Hive-partitioned Zstd NDJSON files
        [
          {"api", %({"latency":10}\n{"latency":20}\n)},
          {"db", %({"latency":50}\n)},
        ].each do |svc, body|
          path = "logs/service=#{svc}/events.ndjson.zst"
          store.open_write(path) do |io|
            Querious::Connectors::CompressionIO.with_writer(io, path) { |w| w << body }
          end
        end
        session.register_listing("logs_lake", "lake://logs/**/*.ndjson.zst")
        out_nd = session.collect(session.sql("SELECT service, SUM(latency) AS s FROM logs_lake GROUP BY service ORDER BY service"))
        begin
          res = [] of {String, Int64}
          out_nd.each do |b|
            sc = b["service"].as(Querious::Columnar::Utf8ViewArray)
            lc = b["s"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |i| res << {sc[i].not_nil!, lc[i].not_nil!} }
          end
          res.should eq([{"api", 30_i64}, {"db", 50_i64}])
        ensure
          out_nd.each(&.release)
        end
      end
    end
  end
end
