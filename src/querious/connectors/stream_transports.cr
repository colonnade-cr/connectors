require "http/client"
require "http/web_socket"
require "sync"
require "uri"
require "./ndjson"
require "./cdc"
require "querious-engine"

module Querious
  module Connectors
    # Wire payload decoding format for streaming transport connectors.
    enum PayloadFormat : UInt8
      # Plain JSON object or newline-delimited JSON lines (append-only).
      Json
      # Debezium CDC JSON event(s) emitting changelog batches (`ops : Int8Array`).
      DebeziumCdc
    end

    # Shared payload decoder used by SSE, WebSocket, and NATS streaming sources.
    module PayloadDecoder
      extend self

      def decode(
        payload : String,
        schema : Arrow::Schema,
        format : PayloadFormat,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        stripped = payload.strip
        if stripped.empty?
          return format.debezium_cdc? ? DebeziumCdcDecoder.decode_events([] of String, schema, pool) : NdjsonCodec.parse_lines([] of String, schema, pool)
        end

        case format
        when .json?
          decode_json_payload(stripped, schema, pool)
        when .debezium_cdc?
          decode_cdc_payload(stripped, schema, pool)
        else
          raise UnsupportedError.new("Unsupported PayloadFormat: #{format}")
        end
      end

      private def decode_json_payload(
        stripped : String,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        unless stripped.includes?('\n')
          return NdjsonCodec.parse_lines([stripped], schema, pool)
        end

        begin
          # First try as multi-line NDJSON (one JSON object per line)
          NdjsonCodec.parse_lines(stripped.each_line, schema, pool)
        rescue JSON::ParseException
          # Fall back to single pretty-printed multi-line JSON object (e.g. SSE multi-line data)
          parsed = JSON.parse(stripped)
          unless parsed.as_h?
            raise CastError.new("Expected JSON object payload, got #{parsed.raw.class}")
          end
          NdjsonCodec.parse_objects([parsed], schema, pool)
        end
      end

      private def decode_cdc_payload(
        stripped : String,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        unless stripped.includes?('\n')
          return DebeziumCdcDecoder.decode_event(stripped, schema, pool)
        end

        begin
          DebeziumCdcDecoder.decode_events(stripped.each_line, schema, pool)
        rescue JSON::ParseException
          parsed = JSON.parse(stripped)
          DebeziumCdcDecoder.decode_any([parsed], schema, pool)
        end
      end
    end

    # --------------------------------------------------------------------------
    # Server-Sent Events (SSE) Parser & Streaming TableProvider
    # --------------------------------------------------------------------------

    # Parsed Server-Sent Event frame from a `text/event-stream` response.
    struct SseEvent
      getter event : String?
      getter data : String
      getter id : String?
      getter retry_ms : Int64?

      def initialize(@data : String, @event : String? = nil, @id : String? = nil, @retry_ms : Int64? = nil)
      end
    end

    # Incremental W3C `text/event-stream` parser.
    # Handles multi-line `data:` fields, `event:` / `id:` / `retry:` metadata,
    # `:comment` heartbeats, CRLF/LF line endings, and clean EOF flush.
    module SseParser
      extend self

      def each_event(io : IO, & : SseEvent ->) : Nil
        event_type : String? = nil
        event_id : String? = nil
        retry_ms : Int64? = nil
        data_lines = [] of String

        while (raw_line = io.gets(chomp: false))
          line = raw_line.chomp('\n').chomp('\r')

          if line.empty?
            unless data_lines.empty?
              yield SseEvent.new(data_lines.join('\n'), event_type, event_id, retry_ms)
              data_lines.clear
            end
            event_type = nil
            next
          end

          # SSE comment / keep-alive heartbeat line
          next if line.starts_with?(':')

          if colon = line.index(':')
            field = line[0...colon]
            value = line[(colon + 1)..]
            value = value[1..] if value.starts_with?(' ')
          else
            field = line
            value = ""
          end

          case field
          when "data"
            data_lines << value
          when "event"
            event_type = value
          when "id"
            event_id = value unless value.includes?('\0')
          when "retry"
            if !value.empty? && value.each_char.all?(&.ascii_number?)
              retry_ms = value.to_i64?
            end
          else
            # Ignore unknown fields
          end
        end

        unless data_lines.empty?
          yield SseEvent.new(data_lines.join('\n'), event_type, event_id, retry_ms)
        end
      end
    end

    # Unbounded streaming `TableProvider` consuming an HTTP Server-Sent Events
    # (`text/event-stream`) endpoint using Crystal stdlib `HTTP::Client`.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("msg", Arrow::DataType.utf8_view, nullable: false)])
    # table = Querious::Connectors::SseSourceTable.new("http://127.0.0.1:8080/events", schema)
    # session = Querious::Session.new
    # session.register_table("sse_events", table)
    # ```
    class SseSourceTable
      include TableProvider

      getter url : String
      getter schema : Arrow::Schema
      getter format : PayloadFormat
      getter headers : HTTP::Headers
      getter event_filter : String?
      getter? reconnect : Bool
      getter max_reconnects : Int32
      getter reconnect_delay : Time::Span

      def initialize(
        @url : String,
        @schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @headers : HTTP::Headers = HTTP::Headers.new,
        @event_filter : String? = nil,
        @reconnect : Bool = true,
        @max_reconnects : Int32 = 5,
        @reconnect_delay : Time::Span = 25.milliseconds,
      )
      end

      def boundedness : Boundedness
        Boundedness::Unbounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        SseScanExec.new(
          @url,
          @schema,
          @format,
          @headers,
          @event_filter,
          projection,
          fetch,
          reconnect: @reconnect,
          max_reconnects: @max_reconnects,
          reconnect_delay: @reconnect_delay,
        )
      end
    end

    # Physical scan operator for `SseSourceTable`.
    class SseScanExec < ExecutionPlan
      getter url : String
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter format : PayloadFormat
      getter headers : HTTP::Headers
      getter event_filter : String?
      getter projection : Array(Int32)?
      getter fetch : Int64?
      getter? reconnect : Bool
      getter max_reconnects : Int32
      getter reconnect_delay : Time::Span

      def initialize(
        @url : String,
        @full_schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @headers : HTTP::Headers = HTTP::Headers.new,
        @event_filter : String? = nil,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @reconnect : Bool = true,
        @max_reconnects : Int32 = 5,
        @reconnect_delay : Time::Span = 25.milliseconds,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("SseScanExec only has 1 partition, got #{partition}") unless partition == 0
        SseStream.new(
          @url,
          @schema,
          @format,
          @headers,
          @event_filter,
          @fetch,
          @reconnect,
          @max_reconnects,
          @reconnect_delay,
          context,
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["SseScanExec: #{@url.inspect} format=#{@format}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class SseStream < RecordBatchStream
        getter schema : Arrow::Schema

        @channel : Channel(StreamMessage)
        @cancellation : CancellationToken
        @closed = Atomic(Bool).new(false)
        @transport_mutex = Sync::Mutex.new
        @client : HTTP::Client? = nil
        @close_ch = Channel(Nil).new(1)
        @done = Channel(Nil).new(1)

        def initialize(
          url : String,
          @schema : Arrow::Schema,
          format : PayloadFormat,
          headers : HTTP::Headers,
          event_filter : String?,
          fetch : Int64?,
          reconnect : Bool,
          max_reconnects : Int32,
          reconnect_delay : Time::Span,
          context : TaskContext,
        )
          @channel = Channel(StreamMessage).new(context.channel_capacity)
          @cancellation = context.cancellation
          sender = StreamSender.new(@channel, @cancellation)
          pool = context.memory_pool

          context.execution_context.spawn do
            run_producer(url, format, headers, event_filter, fetch, reconnect, max_reconnects, reconnect_delay, sender, pool)
          end
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get

          msg = @channel.receive?
          return EndOfStream.new if msg.nil?

          if msg.is_a?(StreamError)
            close
            raise msg.exception
          end

          if msg.is_a?(EndOfStream)
            @closed.set(true)
          end

          msg
        end

        def close : Nil
          return if @closed.swap(true)

          @cancellation.cancel
          @close_ch.close
          close_transport
          @channel.close
          drain_channel

          # Wait for the background HTTP reader fiber to exit so zero pool
          # allocations can race after `#close` returns.
          select
          when @done.receive?
          when timeout(2.seconds)
          end
          drain_channel
        end

        private def close_transport : Nil
          @transport_mutex.synchronize do
            @client.try do |c|
              c.close rescue nil
            end
            @client = nil
          end
        end

        private def drain_channel : Nil
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end

        private def run_producer(
          url : String,
          format : PayloadFormat,
          headers : HTTP::Headers,
          event_filter : String?,
          fetch : Int64?,
          reconnect : Bool,
          max_reconnects : Int32,
          reconnect_delay : Time::Span,
          sender : StreamSender,
          pool : Arrow::MemoryPool,
        ) : Nil
          emitted = 0_i64
          last_event_id : String? = headers["Last-Event-ID"]?
          current_delay = reconnect_delay
          reconnects = 0
          uri = URI.parse(url)
          path = uri.request_target

          loop do
            break if @closed.get || @cancellation.cancelled?
            break if fetch && emitted >= fetch

            client = HTTP::Client.new(uri)
            registered = @transport_mutex.synchronize do
              if @closed.get || @cancellation.cancelled?
                client.close rescue nil
                false
              else
                @client = client
                true
              end
            end
            return unless registered

            req_headers = headers.dup
            req_headers["Accept"] ||= "text/event-stream"
            req_headers["Cache-Control"] ||= "no-cache"
            if (lei = last_event_id) && !lei.empty?
              req_headers["Last-Event-ID"] = lei
            end

            stop_reconnecting = false
            transport_err : Exception? = nil

            begin
              client.get(path, headers: req_headers) do |response|
                if response.status_code == 204
                  stop_reconnecting = true
                  next
                end
                unless response.status.success?
                  raise Error.new("SSE endpoint #{url.inspect} returned HTTP #{response.status_code}")
                end

                SseParser.each_event(response.body_io) do |evt|
                  break if @closed.get || sender.cancelled?
                  break if fetch && emitted >= fetch

                  if id = evt.id
                    last_event_id = id
                  end
                  if r_ms = evt.retry_ms
                    current_delay = r_ms.clamp(1_i64, 30_000_i64).milliseconds
                  end

                  if (ef = event_filter) && evt.event != ef
                    next
                  end

                  batch = PayloadDecoder.decode(evt.data, @schema, format, pool)
                  if batch.empty?
                    batch.release
                    next
                  end

                  if fetch
                    remaining = (fetch - emitted).to_i32
                    if batch.row_count > remaining
                      sliced = batch.slice(0, remaining)
                      batch.release
                      batch = sliced
                    end
                  end

                  emitted += batch.row_count
                  break unless sender.send(batch)
                  break if fetch && emitted >= fetch
                end
              end
            rescue ex : IO::Error | Socket::Error
              transport_err = ex
            ensure
              close_transport
            end

            break if @closed.get || @cancellation.cancelled?
            break if fetch && emitted >= fetch
            break if stop_reconnecting

            if reconnect && reconnects < max_reconnects
              reconnects += 1
              if current_delay > Time::Span.zero
                select
                when @close_ch.receive?
                  break
                when timeout(current_delay)
                end
              end
              next
            end

            if err = transport_err
              raise err
            end
            break
          end

          begin
            @channel.send(EndOfStream.new) unless @closed.get || @cancellation.cancelled?
          rescue Channel::ClosedError
          end
        rescue ex : IO::Error | Socket::Error
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        rescue ex
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        ensure
          close_transport
          @channel.close
          begin
            @done.send(nil)
          rescue Channel::ClosedError
          end
        end
      end
    end

    # --------------------------------------------------------------------------
    # WebSocket Streaming TableProvider
    # --------------------------------------------------------------------------

    # Unbounded streaming `TableProvider` consuming a WebSocket (`ws://` / `wss://`)
    # endpoint using Crystal stdlib `HTTP::WebSocket`.
    class WebSocketSourceTable
      include TableProvider

      getter url : String
      getter schema : Arrow::Schema
      getter format : PayloadFormat
      getter headers : HTTP::Headers

      def initialize(
        @url : String,
        @schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @headers : HTTP::Headers = HTTP::Headers.new,
      )
      end

      def boundedness : Boundedness
        Boundedness::Unbounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        WebSocketScanExec.new(@url, @schema, @format, @headers, projection, fetch)
      end
    end

    # Physical scan operator for `WebSocketSourceTable`.
    class WebSocketScanExec < ExecutionPlan
      getter url : String
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter format : PayloadFormat
      getter headers : HTTP::Headers
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @url : String,
        @full_schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @headers : HTTP::Headers = HTTP::Headers.new,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("WebSocketScanExec only has 1 partition, got #{partition}") unless partition == 0
        WebSocketStream.new(@url, @schema, @format, @headers, @fetch, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["WebSocketScanExec: #{@url.inspect} format=#{@format}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class WebSocketStream < RecordBatchStream
        getter schema : Arrow::Schema

        @channel : Channel(StreamMessage)
        @cancellation : CancellationToken
        @closed = Atomic(Bool).new(false)
        @transport_mutex = Sync::Mutex.new
        @ws : HTTP::WebSocket? = nil
        @done = Channel(Nil).new(1)

        def initialize(
          url : String,
          @schema : Arrow::Schema,
          format : PayloadFormat,
          headers : HTTP::Headers,
          fetch : Int64?,
          context : TaskContext,
        )
          @channel = Channel(StreamMessage).new(context.channel_capacity)
          @cancellation = context.cancellation
          sender = StreamSender.new(@channel, @cancellation)
          pool = context.memory_pool

          context.execution_context.spawn do
            run_producer(url, format, headers, fetch, sender, pool)
          end
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get

          msg = @channel.receive?
          return EndOfStream.new if msg.nil?

          if msg.is_a?(StreamError)
            close
            raise msg.exception
          end

          if msg.is_a?(EndOfStream)
            @closed.set(true)
          end

          msg
        end

        def close : Nil
          return if @closed.swap(true)

          @cancellation.cancel
          close_transport
          @channel.close
          drain_channel

          select
          when @done.receive?
          when timeout(2.seconds)
          end
          drain_channel
        end

        private def close_transport : Nil
          @transport_mutex.synchronize do
            @ws.try do |socket|
              socket.close rescue nil
            end
            @ws = nil
          end
        end

        private def drain_channel : Nil
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end

        private def run_producer(
          url : String,
          format : PayloadFormat,
          headers : HTTP::Headers,
          fetch : Int64?,
          sender : StreamSender,
          pool : Arrow::MemoryPool,
        ) : Nil
          emitted = 0_i64
          ws = HTTP::WebSocket.new(URI.parse(url), headers: headers)

          registered = @transport_mutex.synchronize do
            if @closed.get || @cancellation.cancelled?
              ws.close rescue nil
              false
            else
              @ws = ws
              true
            end
          end
          return unless registered

          loop do
            break if @closed.get || sender.cancelled?
            break if fetch && emitted >= fetch

            frame = ws.receive?
            break if frame.nil?
            break if @closed.get || sender.cancelled?

            payload = frame.is_a?(String) ? frame : String.new(frame)
            batch = PayloadDecoder.decode(payload, @schema, format, pool)
            if batch.empty?
              batch.release
              next
            end

            if fetch
              remaining = (fetch - emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            emitted += batch.row_count
            break unless sender.send(batch)
          end

          begin
            @channel.send(EndOfStream.new) unless @closed.get || @cancellation.cancelled?
          rescue Channel::ClosedError
          end
        rescue ex : IO::Error | Socket::Error
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        rescue ex
          unless @closed.get || @cancellation.cancelled?
            begin
              @channel.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          end
        ensure
          close_transport
          @channel.close
          begin
            @done.send(nil)
          rescue Channel::ClosedError
          end
        end
      end
    end
  end
end
