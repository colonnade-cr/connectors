require "json"
require "querious-engine"
require "./csv_fast"

module Querious
  module Connectors
    # Zero-allocation streaming byte-slice NDJSON parser populating off-GC columnar
    # builders directly without constructing intermediate `JSON::Any` DOM hashes.
    class FastNdjsonBatchBuilder
      private enum ColKind : UInt8
        Int8
        Int16
        Int32
        Int64
        Timestamp
        Uint8
        Uint16
        Uint32
        Uint64
        Float32
        Float64
        Boolean
        Utf8View
      end

      private alias AnyBuilder = Columnar::PrimitiveArrayBuilder(Int8) |
                                 Columnar::PrimitiveArrayBuilder(Int16) |
                                 Columnar::PrimitiveArrayBuilder(Int32) |
                                 Columnar::PrimitiveArrayBuilder(Int64) |
                                 Columnar::PrimitiveArrayBuilder(UInt8) |
                                 Columnar::PrimitiveArrayBuilder(UInt16) |
                                 Columnar::PrimitiveArrayBuilder(UInt32) |
                                 Columnar::PrimitiveArrayBuilder(UInt64) |
                                 Columnar::PrimitiveArrayBuilder(Float32) |
                                 Columnar::PrimitiveArrayBuilder(Float64) |
                                 FastBooleanArrayBuilder |
                                 Columnar::Utf8ViewArrayBuilder

      getter row_count : Int32 = 0

      @schema : Columnar::Schema
      @pool : Columnar::MemoryPool
      @num_cols : Int32
      @col_kinds : Array(ColKind)
      @col_types : Array(Columnar::DataType)
      @key_bytes : Array(Bytes)
      @key_map : Hash(String, Int32)?
      @builders : Array(AnyBuilder)

      # Pre-allocated single-row scratch slots (zero per-row GC allocations)
      @row_valid : Array(Bool)
      @row_i64 : Array(Int64)
      @row_u64 : Array(UInt64)
      @row_f64 : Array(Float64)
      @row_bool : Array(Bool)
      @row_str_ptr : Array(Pointer(UInt8))
      @row_str_len : Array(Int32)
      @row_str_owned : Array(String?)
      @has_owned_str : Bool = false

      def initialize(@schema : Columnar::Schema, capacity : Int32, @pool : Columnar::MemoryPool)
        @num_cols = @schema.size
        @col_types = Array(Columnar::DataType).new(@num_cols) { |i| @schema[i].data_type }
        @key_bytes = Array(Bytes).new(@num_cols) { |i| @schema[i].name.to_slice }
        @key_map = if @num_cols > 16
                     m = Hash(String, Int32).new(initial_capacity: @num_cols)
                     @schema.fields.each_with_index { |f, idx| m[f.name] = idx }
                     m
                   else
                     nil
                   end

        @col_kinds = Array(ColKind).new(@num_cols) do |i|
          dt = @col_types[i]
          case dt.kind
          when .int8?            then ColKind::Int8
          when .int16?           then ColKind::Int16
          when .int32?, .date32? then ColKind::Int32
          when .int64?, .duration?
            ColKind::Int64
          when .timestamp? then ColKind::Timestamp
          when .uint8?     then ColKind::Uint8
          when .uint16?    then ColKind::Uint16
          when .uint32?    then ColKind::Uint32
          when .uint64?    then ColKind::Uint64
          when .float32?   then ColKind::Float32
          when .float64?   then ColKind::Float64
          when .boolean?   then ColKind::Boolean
          when .utf8_view? then ColKind::Utf8View
          else
            raise UnsupportedError.new("NdjsonCodec does not support column type #{dt}")
          end
        end

        @builders = Array(AnyBuilder).new(@num_cols)
        begin
          @num_cols.times do |i|
            dt = @col_types[i]
            case @col_kinds[i]
            when .int8?
              @builders << Columnar::PrimitiveArrayBuilder(Int8).new(capacity, pool: @pool, data_type: dt)
            when .int16?
              @builders << Columnar::PrimitiveArrayBuilder(Int16).new(capacity, pool: @pool, data_type: dt)
            when .int32?
              @builders << Columnar::PrimitiveArrayBuilder(Int32).new(capacity, pool: @pool, data_type: dt)
            when .int64?, .timestamp?
              @builders << Columnar::PrimitiveArrayBuilder(Int64).new(capacity, pool: @pool, data_type: dt)
            when .uint8?
              @builders << Columnar::PrimitiveArrayBuilder(UInt8).new(capacity, pool: @pool, data_type: dt)
            when .uint16?
              @builders << Columnar::PrimitiveArrayBuilder(UInt16).new(capacity, pool: @pool, data_type: dt)
            when .uint32?
              @builders << Columnar::PrimitiveArrayBuilder(UInt32).new(capacity, pool: @pool, data_type: dt)
            when .uint64?
              @builders << Columnar::PrimitiveArrayBuilder(UInt64).new(capacity, pool: @pool, data_type: dt)
            when .float32?
              @builders << Columnar::PrimitiveArrayBuilder(Float32).new(capacity, pool: @pool, data_type: dt)
            when .float64?
              @builders << Columnar::PrimitiveArrayBuilder(Float64).new(capacity, pool: @pool, data_type: dt)
            when .boolean?
              @builders << FastBooleanArrayBuilder.new(capacity, @pool)
            when .utf8_view?
              @builders << Columnar::Utf8ViewArrayBuilder.new(capacity, pool: @pool)
            end
          end
        rescue ex
          @builders.each(&.release)
          raise ex
        end

        @row_valid = Array(Bool).new(@num_cols, false)
        @row_i64 = Array(Int64).new(@num_cols, 0_i64)
        @row_u64 = Array(UInt64).new(@num_cols, 0_u64)
        @row_f64 = Array(Float64).new(@num_cols, 0.0)
        @row_bool = Array(Bool).new(@num_cols, false)
        @row_str_ptr = Array(Pointer(UInt8)).new(@num_cols, Pointer(UInt8).null)
        @row_str_len = Array(Int32).new(@num_cols, 0)
        @row_str_owned = Array(String?).new(@num_cols, nil)
      end

      # Parses a single NDJSON line from raw bytes. Returns `true` if a row was
      # appended, `false` if the line was blank/whitespace-only.
      def parse_line(ptr : Pointer(UInt8), len : Int32) : Bool
        pos = skip_ws(ptr, 0, len)
        return false if pos >= len

        if ptr[pos] != '{'.ord.to_u8
          parsed = JSON.parse(String.new(ptr + pos, len - pos))
          raise CastError.new("Expected JSON object per NDJSON line, got #{parsed.raw.class}")
        end
        pos += 1
        pos = skip_ws(ptr, pos, len)

        @row_valid.fill(false)
        if @has_owned_str
          @row_str_owned.fill(nil)
          @has_owned_str = false
        end

        if pos < len && ptr[pos] == '}'.ord.to_u8
          commit_row
          return true
        end

        loop do
          raise JSON::ParseException.new("Expected string key in JSON object", 1, pos + 1) unless pos < len && ptr[pos] == '"'.ord.to_u8
          key_start = pos + 1
          pos, key_escaped = scan_string_end(ptr, key_start, len)
          key_end = pos - 1

          col_idx = if key_escaped
                      unescaped_key = decode_json_string(ptr + key_start - 1, pos - (key_start - 1))
                      lookup_key(unescaped_key.to_unsafe, unescaped_key.bytesize)
                    else
                      lookup_key(ptr + key_start, key_end - key_start)
                    end

          pos = skip_ws(ptr, pos, len)
          raise JSON::ParseException.new("Expected ':' after JSON key", 1, pos + 1) unless pos < len && ptr[pos] == ':'.ord.to_u8
          pos = skip_ws(ptr, pos + 1, len)
          raise JSON::ParseException.new("Unexpected EOF after ':' in JSON object", 1, pos + 1) unless pos < len

          if col_idx < 0
            pos = skip_json_value(ptr, pos, len)
          else
            pos = parse_field_value(col_idx, ptr, pos, len)
          end

          pos = skip_ws(ptr, pos, len)
          raise JSON::ParseException.new("Unexpected EOF in JSON object", 1, pos + 1) unless pos < len
          b = ptr[pos]
          if b == ','.ord.to_u8
            pos = skip_ws(ptr, pos + 1, len)
          elsif b == '}'.ord.to_u8
            break
          else
            raise JSON::ParseException.new("Expected ',' or '}' in JSON object", 1, pos + 1)
          end
        end

        commit_row
        true
      end

      def finish : Columnar::RecordBatch
        cols = Array(Columnar::ColumnArray).new(@num_cols)
        begin
          @builders.each do |b|
            cols << b.finish
          end
          Columnar::RecordBatch.new(@schema, cols, @row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      def release : Nil
        @builders.each(&.release)
      end

      @[AlwaysInline]
      private def skip_ws(ptr : Pointer(UInt8), pos : Int32, len : Int32) : Int32
        while pos < len
          b = ptr[pos]
          break unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\r'.ord.to_u8 || b == '\n'.ord.to_u8
          pos += 1
        end
        pos
      end

      # Scans from byte after opening `"` to byte AFTER closing `"`.
      # Returns `{next_pos, had_escape}`.
      @[AlwaysInline]
      private def scan_string_end(ptr : Pointer(UInt8), start : Int32, len : Int32) : {Int32, Bool}
        pos = start
        escaped = false
        while pos < len
          b = ptr[pos]
          if b == '"'.ord.to_u8
            return {pos + 1, escaped}
          elsif b == '\\'.ord.to_u8
            escaped = true
            pos += 2
            raise JSON::ParseException.new("Unterminated escape in JSON string", 1, pos) if pos > len
          else
            pos += 1
          end
        end
        raise JSON::ParseException.new("Unterminated JSON string", 1, pos)
      end

      private def decode_json_string(ptr : Pointer(UInt8), len : Int32) : String
        JSON::PullParser.new(String.new(ptr, len)).read_string
      end

      @[AlwaysInline]
      private def lookup_key(ptr : Pointer(UInt8), len : Int32) : Int32
        if map = @key_map
          return map[String.new(ptr, len)]? || -1
        end
        key_bytes = @key_bytes
        n = key_bytes.size
        first = len > 0 ? ptr[0] : 0_u8
        last = len > 0 ? ptr[len - 1] : 0_u8
        i = 0
        while i < n
          kb = key_bytes[i]
          if kb.size == len
            if len == 0 || (kb.to_unsafe[0] == first && kb.to_unsafe[len - 1] == last && LibC.memcmp(kb.to_unsafe.as(Void*), ptr.as(Void*), len.to_u64) == 0)
              return i
            end
          end
          i += 1
        end
        -1
      end

      @[AlwaysInline]
      private def scan_number_end(ptr : Pointer(UInt8), start : Int32, len : Int32) : {Int32, Bool}
        pos = start
        is_float = false
        while pos < len
          b = ptr[pos]
          if (b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8) || b == '-'.ord.to_u8 || b == '+'.ord.to_u8
            pos += 1
          elsif b == '.'.ord.to_u8 || b == 'e'.ord.to_u8 || b == 'E'.ord.to_u8
            is_float = true
            pos += 1
          else
            break
          end
        end
        raise JSON::ParseException.new("Invalid JSON number", 1, start + 1) if pos == start
        {pos, is_float}
      end

      private def skip_json_value(ptr : Pointer(UInt8), pos : Int32, len : Int32) : Int32
        b = ptr[pos]
        case b
        when '"'.ord.to_u8
          next_pos, _ = scan_string_end(ptr, pos + 1, len)
          next_pos
        when '{'.ord.to_u8, '['.ord.to_u8
          depth = 1
          pos += 1
          while pos < len && depth > 0
            c = ptr[pos]
            if c == '"'.ord.to_u8
              pos, _ = scan_string_end(ptr, pos + 1, len)
            elsif c == '{'.ord.to_u8 || c == '['.ord.to_u8
              depth += 1
              pos += 1
            elsif c == '}'.ord.to_u8 || c == ']'.ord.to_u8
              depth -= 1
              pos += 1
            else
              pos += 1
            end
          end
          raise JSON::ParseException.new("Unterminated JSON container", 1, pos) if depth != 0
          pos
        when 't'.ord.to_u8
          raise JSON::ParseException.new("Invalid JSON literal", 1, pos + 1) unless pos + 4 <= len && ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          pos + 4
        when 'f'.ord.to_u8
          raise JSON::ParseException.new("Invalid JSON literal", 1, pos + 1) unless pos + 5 <= len && ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          pos + 5
        when 'n'.ord.to_u8
          raise JSON::ParseException.new("Invalid JSON literal", 1, pos + 1) unless pos + 4 <= len && ptr[pos + 1] == 'u'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 'l'.ord.to_u8
          pos + 4
        else
          next_pos, _ = scan_number_end(ptr, pos, len)
          next_pos
        end
      end

      @[AlwaysInline]
      private def parse_field_value(col_idx : Int32, ptr : Pointer(UInt8), pos : Int32, len : Int32) : Int32
        b = ptr[pos]
        # Fast null check
        if b == 'n'.ord.to_u8
          raise JSON::ParseException.new("Invalid JSON literal", 1, pos + 1) unless pos + 4 <= len && ptr[pos + 1] == 'u'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 'l'.ord.to_u8
          @row_valid[col_idx] = false
          return pos + 4
        end

        kind = @col_kinds[col_idx]
        case kind
        when .int64?, .int32?, .int16?, .int8?
          val, next_pos = parse_signed_int_value(ptr, pos, len)
          @row_i64[col_idx] = val
          @row_valid[col_idx] = true
          next_pos
        when .uint64?, .uint32?, .uint16?, .uint8?
          val, next_pos = parse_unsigned_int_value(ptr, pos, len)
          @row_u64[col_idx] = val
          @row_valid[col_idx] = true
          next_pos
        when .float64?, .float32?
          val, next_pos = parse_float_value(ptr, pos, len)
          @row_f64[col_idx] = val
          @row_valid[col_idx] = true
          next_pos
        when .boolean?
          val, next_pos = parse_bool_value(ptr, pos, len)
          @row_bool[col_idx] = val
          @row_valid[col_idx] = true
          next_pos
        when .utf8_view?
          if b == '"'.ord.to_u8
            val_start = pos + 1
            next_pos, escaped = scan_string_end(ptr, val_start, len)
            if escaped
              s = decode_json_string(ptr + pos, next_pos - pos)
              @row_str_owned[col_idx] = s
              @row_str_ptr[col_idx] = s.to_unsafe
              @row_str_len[col_idx] = s.bytesize
              @has_owned_str = true
            else
              @row_str_ptr[col_idx] = ptr + val_start
              @row_str_len[col_idx] = (next_pos - 1) - val_start
            end
            @row_valid[col_idx] = true
            next_pos
          else
            end_pos = skip_json_value(ptr, pos, len)
            s = JSON.parse(String.new(ptr + pos, end_pos - pos)).to_json
            @row_str_owned[col_idx] = s
            @row_str_ptr[col_idx] = s.to_unsafe
            @row_str_len[col_idx] = s.bytesize
            @has_owned_str = true
            @row_valid[col_idx] = true
            end_pos
          end
        when .timestamp?
          val, next_pos = parse_timestamp_value(ptr, pos, len, @col_types[col_idx])
          @row_i64[col_idx] = val
          @row_valid[col_idx] = true
          next_pos
        else
          raise UnsupportedError.new("Unsupported NDJSON column kind: #{kind}")
        end
      end

      @[AlwaysInline]
      private def parse_signed_int_value(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Int64, Int32}
        b = ptr[pos]
        if (b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8) || b == '-'.ord.to_u8
          end_pos, is_float = scan_number_end(ptr, pos, len)
          val = is_float ? FastParse.parse_f64(ptr + pos, end_pos - pos).to_i64 : FastParse.parse_i64(ptr + pos, end_pos - pos)
          {val, end_pos}
        elsif b == '"'.ord.to_u8
          end_pos, escaped = scan_string_end(ptr, pos + 1, len)
          s = escaped ? decode_json_string(ptr + pos, end_pos - pos) : String.new(ptr + pos + 1, (end_pos - 1) - (pos + 1))
          {s.to_i64, end_pos}
        elsif b == 't'.ord.to_u8 && pos + 4 <= len && ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          {1_i64, pos + 4}
        elsif b == 'f'.ord.to_u8 && pos + 5 <= len && ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          {0_i64, pos + 5}
        else
          end_pos = skip_json_value(ptr, pos, len)
          raise CastError.new("Cannot cast JSON value #{String.new(ptr + pos, end_pos - pos)} to Int64")
        end
      end

      @[AlwaysInline]
      private def parse_unsigned_int_value(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {UInt64, Int32}
        b = ptr[pos]
        if b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8
          end_pos, is_float = scan_number_end(ptr, pos, len)
          val = is_float ? FastParse.parse_f64(ptr + pos, end_pos - pos).to_u64 : FastParse.parse_u64(ptr + pos, end_pos - pos)
          {val, end_pos}
        elsif b == '-'.ord.to_u8
          end_pos, _ = scan_number_end(ptr, pos, len)
          raise CastError.new("Negative value #{String.new(ptr + pos, end_pos - pos)} cannot cast to unsigned integer")
        elsif b == '"'.ord.to_u8
          end_pos, escaped = scan_string_end(ptr, pos + 1, len)
          s = escaped ? decode_json_string(ptr + pos, end_pos - pos) : String.new(ptr + pos + 1, (end_pos - 1) - (pos + 1))
          {s.to_u64, end_pos}
        elsif b == 't'.ord.to_u8 && pos + 4 <= len && ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          {1_u64, pos + 4}
        elsif b == 'f'.ord.to_u8 && pos + 5 <= len && ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          {0_u64, pos + 5}
        else
          end_pos = skip_json_value(ptr, pos, len)
          raise CastError.new("Cannot cast JSON value #{String.new(ptr + pos, end_pos - pos)} to UInt64")
        end
      end

      @[AlwaysInline]
      private def parse_float_value(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Float64, Int32}
        b = ptr[pos]
        if (b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8) || b == '-'.ord.to_u8
          end_pos, _ = scan_number_end(ptr, pos, len)
          {FastParse.parse_f64(ptr + pos, end_pos - pos), end_pos}
        elsif b == '"'.ord.to_u8
          end_pos, escaped = scan_string_end(ptr, pos + 1, len)
          s = escaped ? decode_json_string(ptr + pos, end_pos - pos) : String.new(ptr + pos + 1, (end_pos - 1) - (pos + 1))
          {s.to_f64, end_pos}
        elsif b == 't'.ord.to_u8 && pos + 4 <= len && ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          {1.0, pos + 4}
        elsif b == 'f'.ord.to_u8 && pos + 5 <= len && ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          {0.0, pos + 5}
        else
          end_pos = skip_json_value(ptr, pos, len)
          raise CastError.new("Cannot cast JSON value #{String.new(ptr + pos, end_pos - pos)} to Float64")
        end
      end

      @[AlwaysInline]
      private def parse_bool_value(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Bool, Int32}
        b = ptr[pos]
        if b == 't'.ord.to_u8 && pos + 4 <= len && ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          {true, pos + 4}
        elsif b == 'f'.ord.to_u8 && pos + 5 <= len && ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          {false, pos + 5}
        elsif (b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8) || b == '-'.ord.to_u8
          end_pos, is_float = scan_number_end(ptr, pos, len)
          raise CastError.new("Cannot cast JSON float to Bool") if is_float
          {FastParse.parse_i64(ptr + pos, end_pos - pos) != 0_i64, end_pos}
        elsif b == '"'.ord.to_u8
          end_pos, escaped = scan_string_end(ptr, pos + 1, len)
          s = escaped ? decode_json_string(ptr + pos, end_pos - pos) : String.new(ptr + pos + 1, (end_pos - 1) - (pos + 1))
          low = s.strip.downcase
          if low == "true" || low == "1"
            {true, end_pos}
          elsif low == "false" || low == "0"
            {false, end_pos}
          else
            raise CastError.new("Cannot cast JSON string #{s.inspect} to Bool")
          end
        else
          end_pos = skip_json_value(ptr, pos, len)
          raise CastError.new("Cannot cast JSON value #{String.new(ptr + pos, end_pos - pos)} to Bool")
        end
      end

      private def parse_timestamp_value(ptr : Pointer(UInt8), pos : Int32, len : Int32, dt : Columnar::DataType) : {Int64, Int32}
        b = ptr[pos]
        if (b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8) || b == '-'.ord.to_u8
          end_pos, is_float = scan_number_end(ptr, pos, len)
          val = is_float ? FastParse.parse_f64(ptr + pos, end_pos - pos).to_i64 : FastParse.parse_i64(ptr + pos, end_pos - pos)
          {val, end_pos}
        elsif b == '"'.ord.to_u8
          end_pos, escaped = scan_string_end(ptr, pos + 1, len)
          s = escaped ? decode_json_string(ptr + pos, end_pos - pos) : String.new(ptr + pos + 1, (end_pos - 1) - (pos + 1))
          if num = s.to_i64?
            return {num, end_pos}
          end
          t = Time.parse_rfc3339(s)
          ts = case dt.time_unit
               when Columnar::TimeUnit::Second      then t.to_unix.to_i64
               when Columnar::TimeUnit::Millisecond then t.to_unix_ms.to_i64
               when Columnar::TimeUnit::Microsecond then (t.to_unix_ns // 1_000).to_i64
               else                                      t.to_unix_ns.to_i64
               end
          {ts, end_pos}
        else
          end_pos = skip_json_value(ptr, pos, len)
          raise CastError.new("Cannot cast JSON value #{String.new(ptr + pos, end_pos - pos)} to Timestamp")
        end
      end

      @[AlwaysInline]
      private def commit_row : Nil
        i = 0
        n = @num_cols
        while i < n
          valid = @row_valid[i]
          builder = @builders[i]
          case @col_kinds[i]
          when .int64?, .timestamp?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int64))
            valid ? b.append(@row_i64[i]) : b.append_null
          when .int32?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int32))
            valid ? b.append(@row_i64[i].to_i32) : b.append_null
          when .int16?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int16))
            valid ? b.append(@row_i64[i].to_i16) : b.append_null
          when .int8?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int8))
            valid ? b.append(@row_i64[i].to_i8) : b.append_null
          when .uint64?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(UInt64))
            valid ? b.append(@row_u64[i]) : b.append_null
          when .uint32?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(UInt32))
            valid ? b.append(@row_u64[i].to_u32) : b.append_null
          when .uint16?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(UInt16))
            valid ? b.append(@row_u64[i].to_u16) : b.append_null
          when .uint8?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(UInt8))
            valid ? b.append(@row_u64[i].to_u8) : b.append_null
          when .float64?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Float64))
            valid ? b.append(@row_f64[i]) : b.append_null
          when .float32?
            b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Float32))
            valid ? b.append(@row_f64[i].to_f32) : b.append_null
          when .boolean?
            b = builder.unsafe_as(FastBooleanArrayBuilder)
            valid ? b.append(@row_bool[i]) : b.append_null
          when .utf8_view?
            b = builder.unsafe_as(Columnar::Utf8ViewArrayBuilder)
            if valid
              b.append_bytes(Slice.new(@row_str_ptr[i], @row_str_len[i]))
            else
              b.append_null
            end
          end
          i += 1
        end
        @row_count += 1
      end
    end

    # Pull-based zero-allocation streaming NDJSON batch reader for bounded `NdjsonScanExec`.
    class FastNdjsonBatchStream < RecordBatchStream
      getter schema : Columnar::Schema

      @io : IO?
      @slice : Bytes = Bytes.empty
      @pos : Int32 = 0
      @is_memory : Bool = false
      @eof : Bool = false
      @read_buf : Bytes = Bytes.empty
      @buf_start : Int32 = 0
      @buf_end : Int32 = 0

      @batch_size : Int32
      @fetch : Int64?
      @pool : Columnar::MemoryPool
      @cancel : CancellationToken
      @emitted : Int64 = 0_i64
      @wm_sent : Bool = false
      @closed : Bool = false

      def initialize(
        store : IOStore::ObjectStore,
        path : String,
        @schema : Columnar::Schema,
        @batch_size : Int32,
        @fetch : Int64?,
        @pool : Columnar::MemoryPool,
        @cancel : CancellationToken,
      )
        io = store.open_read_io(path)
        @io = io
        if io.is_a?(IO::Memory)
          @is_memory = true
          @slice = io.to_slice
          @pos = io.pos.to_i32
          @eof = @pos >= @slice.size
        else
          @is_memory = false
          @read_buf = Bytes.new(262_144)
          @buf_start = 0
          @buf_end = 0
          refill_buffer
        end
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed
        if @cancel.cancelled?
          close
          return EndOfStream.new
        end

        if (f = @fetch) && @emitted >= f
          return finish_stream
        end
        return finish_stream if @eof

        max_rows = @batch_size
        if f = @fetch
          rem = (f - @emitted).to_i32
          max_rows = rem if rem < max_rows
        end
        return finish_stream if max_rows <= 0

        builder = FastNdjsonBatchBuilder.new(@schema, Math.min(max_rows, 8_192), @pool)
        begin
          while builder.row_count < max_rows
            line_info = next_line_slice
            break unless line_info
            line_ptr, line_len = line_info
            builder.parse_line(line_ptr, line_len)
          end

          if builder.row_count == 0
            builder.release
            return finish_stream
          end

          batch = builder.finish
          @emitted += batch.row_count.to_i64
          batch
        rescue ex
          builder.release
          raise ex
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        if io = @io
          @io = nil
          io.close rescue nil
        end
      end

      private def finish_stream : StreamMessage
        unless @wm_sent
          @wm_sent = true
          return Watermark::MAX
        end
        close
        EndOfStream.new
      end

      private def refill_buffer : Nil
        io = @io
        unless io
          @eof = true
          return
        end
        rem = @buf_end - @buf_start
        if rem > 0 && @buf_start > 0
          @read_buf.to_unsafe.move_from(@read_buf.to_unsafe + @buf_start, rem)
        end
        @buf_start = 0
        @buf_end = rem

        if @buf_end == @read_buf.size
          new_buf = Bytes.new(@read_buf.size * 2)
          new_buf.to_unsafe.copy_from(@read_buf.to_unsafe, @buf_end)
          @read_buf = new_buf
        end

        n = io.read(@read_buf[@buf_end..])
        if n == 0
          @eof = true if @buf_end == 0
        else
          @buf_end += n
        end
      end

      private def next_line_slice : {Pointer(UInt8), Int32}?
        if @is_memory
          total = @slice.size
          return nil if @pos >= total
          ptr = @slice.to_unsafe
          start = @pos
          nl = LibC.memchr((ptr + start).as(Void*), '\n'.ord, (total - start).to_u64)
          if nl.null?
            line_end = total
            @pos = total
            @eof = true
          else
            line_end = (nl.as(Pointer(UInt8)) - ptr).to_i32
            @pos = line_end + 1
            @eof = true if @pos >= total
          end
          {ptr + start, line_end - start}
        else
          loop do
            avail = @buf_end - @buf_start
            if avail > 0
              ptr = @read_buf.to_unsafe + @buf_start
              nl = LibC.memchr(ptr.as(Void*), '\n'.ord, avail.to_u64)
              unless nl.null?
                line_len = (nl.as(Pointer(UInt8)) - ptr).to_i32
                @buf_start += line_len + 1
                return {ptr, line_len}
              end
            end

            prev_end = @buf_end
            refill_buffer
            if @buf_end == prev_end
              rem = @buf_end - @buf_start
              if rem > 0
                ptr = @read_buf.to_unsafe + @buf_start
                @buf_start = @buf_end
                @eof = true
                return {ptr, rem}
              end
              @eof = true
              return nil
            end
          end
        end
      end
    end
  end
end
