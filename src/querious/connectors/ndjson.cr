require "json"
require "querious-engine"

module Querious
  module Connectors
    # Streaming NDJSON (Newline-Delimited JSON) codec for converting between
    # JSON text lines and off-GC `Columnar::RecordBatch`es.
    module NdjsonCodec
      extend self

      # Parses an enumerable of NDJSON lines into a single `RecordBatch` matching
      # `schema`. Blank lines are skipped; missing or `null` JSON fields become
      # columnar NULLs.
      def parse_lines(
        lines : Enumerable(String),
        schema : Columnar::Schema,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::RecordBatch
        objects = [] of JSON::Any
        lines.each do |raw_line|
          stripped = raw_line.strip
          next if stripped.empty?
          parsed = JSON.parse(stripped)
          unless parsed.as_h?
            raise CastError.new("Expected JSON object per NDJSON line, got #{parsed.raw.class}")
          end
          objects << parsed
        end
        parse_objects(objects, schema, pool)
      end

      # Converts pre-parsed `JSON::Any` objects (hashes) into a `RecordBatch`.
      def parse_objects(
        objects : Array(JSON::Any),
        schema : Columnar::Schema,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        ops : Columnar::Int8Array? = nil,
      ) : Columnar::RecordBatch
        cols = build_columns(objects, schema, pool)
        begin
          Columnar::RecordBatch.new(schema, cols, objects.size, nil, ops)
        rescue ex
          cols.each(&.release)
          ops.try(&.release)
          raise ex
        end
      end

      # Builds one off-GC `ColumnArray` per field in `schema` from `objects`.
      def build_columns(
        objects : Array(JSON::Any),
        schema : Columnar::Schema,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::ColumnArray)
        row_count = objects.size
        cols = Array(Columnar::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |field|
            cols << build_column(objects, field.name, field.data_type, row_count, pool)
          end
          cols
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Writes every logical row of `batch` (respecting `SelectionVector`) to
      # `io` as a newline-delimited JSON object using `JSON::Builder`.
      def write_batch(io : IO, batch : Columnar::RecordBatch) : Nil
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            write_row(io, batch, sel_ptr[k].to_i32)
            io << '\n'
          end
        else
          batch.physical_row_count.times do |r|
            write_row(io, batch, r)
            io << '\n'
          end
        end
      end

      # Writes a single row at physical index `r` as a JSON object (without trailing newline).
      def write_row(io : IO, batch : Columnar::RecordBatch, r : Int32) : Nil
        JSON.build(io) do |json|
          json.object do
            batch.schema.fields.each_with_index do |field, c_idx|
              col = batch[c_idx]
              if col.null?(r)
                json.field(field.name, nil)
              else
                case col
                when Columnar::Int8Array    then json.field(field.name, col.raw_value(r))
                when Columnar::Int16Array   then json.field(field.name, col.raw_value(r))
                when Columnar::Int32Array   then json.field(field.name, col.raw_value(r))
                when Columnar::Int64Array   then json.field(field.name, col.raw_value(r))
                when Columnar::UInt8Array   then json.field(field.name, col.raw_value(r))
                when Columnar::UInt16Array  then json.field(field.name, col.raw_value(r))
                when Columnar::UInt32Array  then json.field(field.name, col.raw_value(r))
                when Columnar::UInt64Array  then json.field(field.name, col.raw_value(r))
                when Columnar::Float32Array then json.field(field.name, col.raw_value(r))
                when Columnar::Float64Array then json.field(field.name, col.raw_value(r))
                when Columnar::BooleanArray then json.field(field.name, col.raw_value(r))
                when Columnar::Utf8ViewArray
                  json.field(field.name, String.new(col.raw_bytes(r)))
                else
                  raise UnsupportedError.new("NdjsonCodec cannot serialize column type #{col.class}")
                end
              end
            end
          end
        end
      end

      # Serializes a single row at physical index `r` to a JSON object string.
      def row_to_json(batch : Columnar::RecordBatch, r : Int32) : String
        String.build { |io| write_row(io, batch, r) }
      end

      # Infers a `Columnar::Schema` from sample NDJSON lines.
      # Preserves key discovery order, widens Int64+Float64 -> Float64, falls
      # back to Utf8View for mixed or all-null columns, and marks fields nullable.
      def infer_schema(sample_lines : Array(String)) : Columnar::Schema
        field_order = [] of String
        field_types = {} of String => Columnar::DataType?

        sample_lines.each do |raw_line|
          stripped = raw_line.strip
          next if stripped.empty?
          parsed = JSON.parse(stripped)
          hash = parsed.as_h?
          next unless hash

          hash.each do |key, val|
            unless field_types.has_key?(key)
              field_order << key
              field_types[key] = nil
            end

            raw = val.raw
            next if raw.nil?

            inferred = infer_json_type(raw)
            existing = field_types[key]
            field_types[key] = merge_inferred_types(existing, inferred)
          end
        end

        fields = field_order.map do |name|
          dt = field_types[name] || Columnar::DataType.utf8_view
          Columnar::Field.new(name, dt, nullable: true)
        end
        Columnar::Schema.new(fields)
      end

      # Infers schema by reading up to `sample_rows` non-empty lines from an `ObjectStore`.
      def infer_schema(
        store : IOStore::ObjectStore,
        path : String,
        sample_rows : Int32 = 100,
      ) : Columnar::Schema
        samples = [] of String
        store.open_read(path) do |io|
          while samples.size < sample_rows
            line = io.gets
            break unless line
            stripped = line.strip
            next if stripped.empty?
            samples << stripped
          end
        end
        infer_schema(samples)
      end

      private def infer_json_type(raw : JSON::Any::Type) : Columnar::DataType
        case raw
        when Bool    then Columnar::DataType.boolean
        when Int64   then Columnar::DataType.int64
        when Float64 then Columnar::DataType.float64
        when String  then Columnar::DataType.utf8_view
        else              Columnar::DataType.utf8_view
        end
      end

      private def merge_inferred_types(
        existing : Columnar::DataType?,
        incoming : Columnar::DataType,
      ) : Columnar::DataType
        return incoming if existing.nil?
        return existing if existing == incoming

        # Widen Int64 + Float64 -> Float64
        if (existing.kind.int64? && incoming.kind.float64?) ||
           (existing.kind.float64? && incoming.kind.int64?)
          return Columnar::DataType.float64
        end

        # Fall back to Utf8View for any heterogeneous types
        Columnar::DataType.utf8_view
      end

      private def extract_field(obj : JSON::Any, key : String) : JSON::Any::Type
        hash = obj.as_h?
        return nil unless hash
        val = hash[key]?
        val ? val.raw : nil
      end

      private def build_column(
        objects : Array(JSON::Any),
        key : String,
        dt : Columnar::DataType,
        row_count : Int32,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case dt.kind
        when .int8?
          build_int_column(Int8, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i8 }
        when .int16?
          build_int_column(Int16, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i16 }
        when .int32?, .date32?
          build_int_column(Int32, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i32 }
        when .int64?, .duration?
          build_int_column(Int64, objects, key, dt, row_count, pool) { |v| coerce_i64(v) }
        when .timestamp?
          build_int_column(Int64, objects, key, dt, row_count, pool) { |v| coerce_timestamp(v, dt) }
        when .uint8?
          build_int_column(UInt8, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u8 }
        when .uint16?
          build_int_column(UInt16, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u16 }
        when .uint32?
          build_int_column(UInt32, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u32 }
        when .uint64?
          build_int_column(UInt64, objects, key, dt, row_count, pool) { |v| coerce_u64(v) }
        when .float32?
          build_float_column(Float32, objects, key, dt, row_count, pool) { |v| coerce_f64(v).to_f32 }
        when .float64?
          build_float_column(Float64, objects, key, dt, row_count, pool) { |v| coerce_f64(v) }
        when .boolean?
          vals = Array(Bool?).new(row_count) do |i|
            raw = extract_field(objects[i], key)
            raw.nil? ? nil : coerce_bool(raw)
          end
          Columnar::BooleanArray.from_nullable(vals, pool: pool)
        when .utf8_view?
          b = Columnar::Utf8ViewArrayBuilder.new(row_count, pool: pool)
          begin
            objects.each do |obj|
              raw = extract_field(obj, key)
              if raw.nil?
                b.append_null
              elsif raw.is_a?(String)
                b.append(raw)
              else
                b.append(JSON::Any.new(raw).to_json)
              end
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        else
          raise UnsupportedError.new("NdjsonCodec does not support column type #{dt}")
        end
      end

      private def build_int_column(
        type : T.class,
        objects : Array(JSON::Any),
        key : String,
        dt : Columnar::DataType,
        row_count : Int32,
        pool : Columnar::MemoryPool,
        & : JSON::Any::Type -> T
      ) : Columnar::PrimitiveArray(T) forall T
        b = Columnar::PrimitiveArrayBuilder(T).new(row_count, pool: pool, data_type: dt)
        begin
          objects.each do |obj|
            raw = extract_field(obj, key)
            if raw.nil?
              b.append_null
            else
              b.append(yield raw)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      end

      private def build_float_column(
        type : T.class,
        objects : Array(JSON::Any),
        key : String,
        dt : Columnar::DataType,
        row_count : Int32,
        pool : Columnar::MemoryPool,
        & : JSON::Any::Type -> T
      ) : Columnar::PrimitiveArray(T) forall T
        b = Columnar::PrimitiveArrayBuilder(T).new(row_count, pool: pool, data_type: dt)
        begin
          objects.each do |obj|
            raw = extract_field(obj, key)
            if raw.nil?
              b.append_null
            else
              b.append(yield raw)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      end

      private def coerce_i64(raw : JSON::Any::Type) : Int64
        case raw
        when Int64   then raw
        when Float64 then raw.to_i64
        when String  then raw.to_i64
        when Bool    then raw ? 1_i64 : 0_i64
        else              raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Int64")
        end
      end

      private def coerce_u64(raw : JSON::Any::Type) : UInt64
        case raw
        when Int64
          raise CastError.new("Negative value #{raw} cannot cast to unsigned integer") if raw < 0
          raw.to_u64
        when Float64
          raise CastError.new("Negative value #{raw} cannot cast to unsigned integer") if raw < 0
          raw.to_u64
        when String then raw.to_u64
        when Bool   then raw ? 1_u64 : 0_u64
        else             raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to UInt64")
        end
      end

      private def coerce_f64(raw : JSON::Any::Type) : Float64
        case raw
        when Float64 then raw
        when Int64   then raw.to_f64
        when String  then raw.to_f64
        when Bool    then raw ? 1.0 : 0.0
        else              raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Float64")
        end
      end

      private def coerce_bool(raw : JSON::Any::Type) : Bool
        case raw
        when Bool  then raw
        when Int64 then raw != 0
        when String
          low = raw.strip.downcase
          return true if low == "true" || low == "1"
          return false if low == "false" || low == "0"
          raise CastError.new("Cannot cast JSON string #{raw.inspect} to Bool")
        else
          raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Bool")
        end
      end

      private def coerce_timestamp(raw : JSON::Any::Type, dt : Columnar::DataType) : Int64
        case raw
        when Int64   then raw
        when Float64 then raw.to_i64
        when String
          if num = raw.to_i64?
            return num
          end
          t = Time.parse_rfc3339(raw)
          case dt.time_unit
          when Columnar::TimeUnit::Second      then t.to_unix.to_i64
          when Columnar::TimeUnit::Millisecond then t.to_unix_ms.to_i64
          when Columnar::TimeUnit::Microsecond then (t.to_unix_ns // 1_000).to_i64
          else                                      t.to_unix_ns.to_i64
          end
        else
          raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Timestamp")
        end
      end
    end

    # Streaming NDJSON `TableProvider` reading from any `IOStore::ObjectStore`
    # with projection pushdown, limit pushdown, and optional file tailing mode.
    class NdjsonTable
      include TableProvider

      getter store : IOStore::ObjectStore
      getter path : String
      getter schema : Columnar::Schema
      getter batch_size : Int32
      getter? tail : Bool
      getter poll_interval : Time::Span

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        schema : Columnar::Schema? = nil,
        @batch_size : Int32 = 8_192,
        infer_rows : Int32 = 100,
        @tail : Bool = false,
        @poll_interval : Time::Span = 20.milliseconds,
      )
        raise ArgumentError.new("batch_size must be >= 1") if @batch_size < 1
        @schema = schema || NdjsonCodec.infer_schema(@store, @path, infer_rows)
      end

      def boundedness : Boundedness
        @tail ? Boundedness::Unbounded : Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        NdjsonScanExec.new(@store, @path, @schema, @batch_size, @tail, @poll_interval, projection, fetch)
      end
    end

    # Physical scan operator for `NdjsonTable`.
    class NdjsonScanExec < ExecutionPlan
      getter store : IOStore::ObjectStore
      getter path : String
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter batch_size : Int32
      getter? tail : Bool
      getter poll_interval : Time::Span
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Columnar::Schema,
        @batch_size : Int32 = 8_192,
        @tail : Bool = false,
        @poll_interval : Time::Span = 20.milliseconds,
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
        (@tail && @fetch.nil?) ? Boundedness::Unbounded : Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("NdjsonScanExec only has 1 partition, got #{partition}") unless partition == 0

        pool = context.memory_pool
        store = @store
        path = @path
        batch_size = @batch_size
        out_schema = @schema
        fetch = @fetch
        tail_mode = @tail
        poll_interval = @poll_interval

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          if tail_mode
            execute_tail(sender, store, path, out_schema, batch_size, fetch, poll_interval, pool)
          else
            execute_bounded(sender, store, path, out_schema, batch_size, fetch, pool)
          end
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["NdjsonScanExec: #{@path.inspect}"]
        parts << "tail=true" if @tail
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private def execute_bounded(
        sender : StreamSender,
        store : IOStore::ObjectStore,
        path : String,
        out_schema : Columnar::Schema,
        batch_size : Int32,
        fetch : Int64?,
        pool : Columnar::MemoryPool,
      ) : Nil
        emitted = 0_i64
        store.open_read(path) do |io|
          loop do
            break if sender.cancelled?
            break if fetch && emitted >= fetch

            max_rows = batch_size
            if fetch
              rem = (fetch - emitted).to_i32
              max_rows = Math.min(max_rows, rem)
            end

            lines = Array(String).new(Math.min(max_rows, 256))
            while lines.size < max_rows
              line = io.gets
              break unless line
              stripped = line.strip
              next if stripped.empty?
              lines << stripped
            end
            break if lines.empty?

            batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
            emitted += batch.row_count
            break unless sender.send(batch)
          end
        end
        sender.send(Watermark::MAX) unless sender.cancelled?
      end

      private def execute_tail(
        sender : StreamSender,
        store : IOStore::ObjectStore,
        path : String,
        out_schema : Columnar::Schema,
        batch_size : Int32,
        fetch : Int64?,
        poll_interval : Time::Span,
        pool : Columnar::MemoryPool,
      ) : Nil
        emitted = 0_i64
        offset = 0_i64
        pending = ""

        loop do
          break if sender.cancelled?
          break if fetch && emitted >= fetch

          size = store.exists?(path) ? store.head_size(path) : 0_i64
          if size > offset
            chunk = store.get_range(path, offset, size - offset)
            offset += chunk.size.to_i64
            pending += String.new(chunk)

            lines = [] of String
            max_rows = batch_size
            if fetch
              rem = (fetch - emitted).to_i32
              max_rows = Math.min(max_rows, rem)
            end

            while (nl = pending.index('\n'))
              raw_line = pending[0...nl]
              pending = pending[(nl + 1)..]
              stripped = raw_line.strip
              next if stripped.empty?
              lines << stripped

              if lines.size >= max_rows
                batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
                emitted += batch.row_count
                return unless sender.send(batch)
                lines.clear
                break if fetch && emitted >= fetch
                if fetch
                  rem = (fetch - emitted).to_i32
                  max_rows = Math.min(batch_size, rem)
                end
              end
            end

            unless lines.empty?
              batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
              emitted += batch.row_count
              return unless sender.send(batch)
            end
          else
            sleep poll_interval
          end
        end
      end
    end

    # Consumes any `RecordBatchStream` and writes NDJSON lines to an `IO` or
    # `IOStore::ObjectStore` path, releasing every batch deterministically.
    class NdjsonSink
      @io : IO?
      @store : IOStore::ObjectStore?
      @path : String?

      def initialize(@io : IO)
      end

      def initialize(@store : IOStore::ObjectStore, @path : String)
      end

      def write_stream(stream : RecordBatchStream) : Int64
        if io = @io
          NdjsonSink.write_stream(stream, io)
        elsif (store = @store) && (path = @path)
          NdjsonSink.write_stream(stream, store, path)
        else
          raise Error.new("NdjsonSink has no output target configured")
        end
      end

      def self.write_stream(stream : RecordBatchStream, io : IO) : Int64
        written = 0_i64
        stream.each_batch do |batch|
          begin
            NdjsonCodec.write_batch(io, batch)
            written += batch.row_count
          ensure
            batch.release
          end
        end
        written
      end

      def self.write_stream(
        stream : RecordBatchStream,
        store : IOStore::ObjectStore,
        path : String,
      ) : Int64
        written = 0_i64
        store.open_write(path) do |io|
          written = write_stream(stream, io)
        end
        written
      end
    end
  end
end
