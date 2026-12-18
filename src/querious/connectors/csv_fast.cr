require "querious-engine"

module Querious
  module Connectors
    # Shared zero-allocation ASCII numeric/boolean parsing helpers used by both
    # the fast byte-slice CSV scanner and the streaming NDJSON scanner.
    module FastParse
      extend self

      # Exact IEEE-754 double powers of 10 (10^0 through 10^22 are all exact in Float64).
      POW10 = StaticArray[
        1.0e0, 1.0e1, 1.0e2, 1.0e3, 1.0e4, 1.0e5, 1.0e6, 1.0e7,
        1.0e8, 1.0e9, 1.0e10, 1.0e11, 1.0e12, 1.0e13, 1.0e14, 1.0e15,
        1.0e16, 1.0e17, 1.0e18, 1.0e19, 1.0e20, 1.0e21, 1.0e22,
      ]

      # Fast zero-allocation Int64 parser from raw ASCII bytes.
      # Falls back to `String#to_i64` for overflow/edge cases so error types remain identical.
      @[AlwaysInline]
      def parse_i64(ptr : Pointer(UInt8), len : Int32) : Int64
        if len > 0 && len <= 18
          i = 0
          neg = false
          b0 = ptr[0]
          if b0 == '-'.ord.to_u8
            neg = true
            i = 1
          elsif b0 == '+'.ord.to_u8
            i = 1
          end
          if i < len
            acc = 0_i64
            ok = true
            while i < len
              d = ptr[i].to_i32 - '0'.ord
              if d < 0 || d > 9
                ok = false
                break
              end
              acc = acc * 10_i64 + d.to_i64
              i += 1
            end
            return neg ? -acc : acc if ok
          end
        end
        String.new(ptr, len).to_i64
      end

      @[AlwaysInline]
      def parse_u64(ptr : Pointer(UInt8), len : Int32) : UInt64
        if len > 0 && len <= 19
          i = 0
          if ptr[0] == '+'.ord.to_u8
            i = 1
          end
          if i < len
            acc = 0_u64
            ok = true
            while i < len
              d = ptr[i].to_i32 - '0'.ord
              if d < 0 || d > 9
                ok = false
                break
              end
              acc = acc * 10_u64 + d.to_u64
              i += 1
            end
            return acc if ok
          end
        end
        String.new(ptr, len).to_u64
      end

      # Fast zero-allocation IEEE-754 Float64 parser for common decimal literals
      # (`[-+]?\d+(?:\.\d+)?` with <= 15 significant digits). Because both mantissa
      # (< 2^53) and 10^frac_digits (<= 10^15 < 10^22) are exact in Float64, a single
      # IEEE-754 division yields the bit-exact nearest Float64. Falls back to
      # `String#to_f64` for scientific notation, > 15 digits, or special strings.
      @[AlwaysInline]
      def parse_f64(ptr : Pointer(UInt8), len : Int32) : Float64
        if len > 0 && len <= 18
          i = 0
          neg = false
          b0 = ptr[0]
          if b0 == '-'.ord.to_u8
            neg = true
            i = 1
          elsif b0 == '+'.ord.to_u8
            i = 1
          end
          if i < len
            mantissa = 0_u64
            digits = 0
            frac_digits = 0
            seen_dot = false
            ok = true
            while i < len
              b = ptr[i]
              if b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8
                mantissa = mantissa * 10_u64 + (b - '0'.ord.to_u8).to_u64
                digits += 1
                frac_digits += 1 if seen_dot
                if digits > 15
                  ok = false
                  break
                end
              elsif b == '.'.ord.to_u8 && !seen_dot
                seen_dot = true
              else
                ok = false
                break
              end
              i += 1
            end
            if ok && digits > 0
              val = frac_digits == 0 ? mantissa.to_f64 : (mantissa.to_f64 / POW10[frac_digits])
              return neg ? -val : val
            end
          end
        end
        String.new(ptr, len).to_f64
      end

      # Fast ASCII case-insensitive boolean check (`"true"` / `"false"`).
      # Returns `true`, `false`, or `nil` if unrecognized.
      @[AlwaysInline]
      def parse_bool_strict?(ptr : Pointer(UInt8), len : Int32) : Bool?
        if len == 4
          if (ptr[0] | 0x20_u8) == 't'.ord.to_u8 &&
             (ptr[1] | 0x20_u8) == 'r'.ord.to_u8 &&
             (ptr[2] | 0x20_u8) == 'u'.ord.to_u8 &&
             (ptr[3] | 0x20_u8) == 'e'.ord.to_u8
            return true
          end
        elsif len == 5
          if (ptr[0] | 0x20_u8) == 'f'.ord.to_u8 &&
             (ptr[1] | 0x20_u8) == 'a'.ord.to_u8 &&
             (ptr[2] | 0x20_u8) == 'l'.ord.to_u8 &&
             (ptr[3] | 0x20_u8) == 's'.ord.to_u8 &&
             (ptr[4] | 0x20_u8) == 'e'.ord.to_u8
            return false
          end
        end
        nil
      end

      @[AlwaysInline]
      def ascii_space?(b : UInt8) : Bool
        b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\r'.ord.to_u8 || b == '\n'.ord.to_u8
      end
    end

    # Direct bit-packed columnar BooleanArray builder avoiding intermediate `Array(Bool?)`.
    class FastBooleanArrayBuilder
      @val_buf : Columnar::AlignedBuffer?
      @val_cap_bits : Int32
      @validity : Columnar::ValidityBitmapBuilder
      @pool : Columnar::MemoryPool
      @length = 0

      def initialize(capacity : Int32, @pool : Columnar::MemoryPool)
        init_bits = Math.max(capacity, 64)
        words = Columnar::ValidityBitmap.words_for_bits(init_bits)
        @val_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: @pool, zero: true)
        @val_cap_bits = words * 64
        @validity = Columnar::ValidityBitmapBuilder.new(capacity, pool: @pool)
      end

      @[AlwaysInline]
      def append(val : Bool) : Nil
        ensure_val_capacity(@length + 1)
        if val
          @val_buf.not_nil!.data_ptr[@length >> 3] |= (1_u8 << (@length & 7))
        end
        @validity.append(true)
        @length += 1
      end

      @[AlwaysInline]
      def append_null : Nil
        ensure_val_capacity(@length + 1)
        @validity.append(false)
        @length += 1
      end

      def finish : Columnar::BooleanArray
        buf = @val_buf.not_nil!
        len = @length
        @val_buf = nil
        @length = 0
        @val_cap_bits = 0
        valid_bm = @validity.finish
        Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(buf, 0, len), valid_bm, len)
      end

      def release : Nil
        if buf = @val_buf
          @val_buf = nil
          buf.release
        end
        @validity.release
      end

      private def ensure_val_capacity(needed_bits : Int32) : Nil
        return if needed_bits <= @val_cap_bits
        new_bits = Math.max(needed_bits, @val_cap_bits * 2)
        words = Columnar::ValidityBitmap.words_for_bits(new_bits)
        new_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: @pool, zero: true)
        if old = @val_buf
          old_bytes = Columnar::ValidityBitmap.words_for_bits(@length) * 8
          new_buf.data_ptr.copy_from(old.data_ptr, old_bytes) if old_bytes > 0
          old.release
        end
        @val_buf = new_buf
        @val_cap_bits = words * 64
      end
    end
  end

  module IOFormat
    # Fast zero-allocation pull-based byte-slice CSV batch stream.
    class FastCsvBatchStream < RecordBatchStream
      getter schema : Columnar::Schema

      private enum ColKind : UInt8
        Int64
        Int32
        Float64
        Boolean
        Utf8View
      end

      @io : IO?
      @slice : Bytes = Bytes.empty
      @pos : Int32 = 0
      @is_memory : Bool = false
      @eof : Bool = false
      @read_buf : Bytes = Bytes.empty
      @buf_start : Int32 = 0
      @buf_end : Int32 = 0

      @col_map : Array(Int32) # src_col -> out_idx (-1 if not projected)
      @col_kinds : Array(ColKind)
      @col_types : Array(Columnar::DataType)
      @num_out_cols : Int32
      @max_src_col : Int32
      @delim : UInt8
      @batch_size : Int32
      @fetch : Int64?
      @pool : Columnar::MemoryPool
      @cancel : CancellationToken
      @emitted : Int64 = 0_i64
      @wm_sent : Bool = false
      @closed : Bool = false
      @unescape_buf = IO::Memory.new(256)

      def initialize(
        store : IOStore::ObjectStore,
        path : String,
        full_schema : Columnar::Schema,
        @schema : Columnar::Schema,
        options : CsvOptions,
        projection : Array(Int32)?,
        @fetch : Int64?,
        @pool : Columnar::MemoryPool,
        @cancel : CancellationToken,
      )
        @delim = options.delimiter.ord.to_u8
        @batch_size = options.batch_size
        col_indices = projection || Array(Int32).new(full_schema.size) { |i| i }
        @num_out_cols = @schema.size

        max_src = -1
        col_indices.each { |c| max_src = c if c > max_src }
        @max_src_col = max_src

        @col_map = Array(Int32).new(max_src + 1, -1)
        col_indices.each_with_index { |src_col, out_idx| @col_map[src_col] = out_idx }

        @col_types = Array(Columnar::DataType).new(@num_out_cols) { |i| @schema[i].data_type }
        @col_kinds = Array(ColKind).new(@num_out_cols) do |i|
          dt = @col_types[i]
          case dt.kind
          when .int64?, .timestamp?, .duration? then ColKind::Int64
          when .int32?                         then ColKind::Int32
          when .float64?                       then ColKind::Float64
          when .boolean?                       then ColKind::Boolean
          when .utf8_view?                     then ColKind::Utf8View
          else
            raise UnsupportedError.new("CSV reader does not support #{dt}")
          end
        end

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

        if options.has_header? && !@eof
          skip_one_line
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
        if @eof
          return finish_stream
        end

        max_rows = @batch_size
        if f = @fetch
          rem = (f - @emitted).to_i32
          max_rows = rem if rem < max_rows
        end
        return finish_stream if max_rows <= 0

        batch = read_next_batch(max_rows)
        if batch.nil?
          return finish_stream
        end

        @emitted += batch.row_count.to_i64
        batch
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
          line_end -= 1 if line_end > start && ptr[line_end - 1] == '\r'.ord.to_u8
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
                line_len -= 1 if line_len > 0 && ptr[line_len - 1] == '\r'.ord.to_u8
                return {ptr, line_len}
              end
            end

            prev_end = @buf_end
            refill_buffer
            if @buf_end == prev_end
              # EOF reached with remaining bytes without trailing newline
              rem = @buf_end - @buf_start
              if rem > 0
                ptr = @read_buf.to_unsafe + @buf_start
                @buf_start = @buf_end
                @eof = true
                rem -= 1 if rem > 0 && ptr[rem - 1] == '\r'.ord.to_u8
                return {ptr, rem}
              end
              @eof = true
              return nil
            end
          end
        end
      end

      private def skip_one_line : Nil
        next_line_slice
      end

      @[AlwaysInline]
      private def line_blank?(ptr : Pointer(UInt8), len : Int32) : Bool
        i = 0
        while i < len
          return false unless Connectors::FastParse.ascii_space?(ptr[i])
          i += 1
        end
        true
      end

      private alias AnyBuilder = Columnar::PrimitiveArrayBuilder(Int64) |
                                 Columnar::PrimitiveArrayBuilder(Int32) |
                                 Columnar::PrimitiveArrayBuilder(Float64) |
                                 Connectors::FastBooleanArrayBuilder |
                                 Columnar::Utf8ViewArrayBuilder

      private def read_next_batch(max_rows : Int32) : Columnar::RecordBatch?
        init_cap = Math.min(max_rows, 8_192)
        builders = Array(AnyBuilder).new(@num_out_cols)
        begin
          @num_out_cols.times do |i|
            dt = @col_types[i]
            case @col_kinds[i]
            when .int64?
              builders << Columnar::PrimitiveArrayBuilder(Int64).new(init_cap, pool: @pool, data_type: dt)
            when .int32?
              builders << Columnar::PrimitiveArrayBuilder(Int32).new(init_cap, pool: @pool, data_type: dt)
            when .float64?
              builders << Columnar::PrimitiveArrayBuilder(Float64).new(init_cap, pool: @pool, data_type: dt)
            when .boolean?
              builders << Connectors::FastBooleanArrayBuilder.new(init_cap, @pool)
            when .utf8_view?
              builders << Columnar::Utf8ViewArrayBuilder.new(init_cap, pool: @pool)
            end
          end

          row_count = 0
          delim = @delim
          col_map = @col_map
          max_src = @max_src_col
          num_out = @num_out_cols
          col_kinds = @col_kinds
          seen = Array(Bool).new(num_out, false)

          while row_count < max_rows
            line_info = next_line_slice
            break unless line_info
            line_ptr, line_len = line_info
            next if line_len == 0 || line_blank?(line_ptr, line_len)

            seen.fill(false)
            pos = 0
            src_col = 0

            loop do
              # Parse one CSV field starting at `pos`
              out_idx = src_col <= max_src ? col_map[src_col] : -1

              if pos < line_len && line_ptr[pos] == '"'.ord.to_u8
                # Quoted RFC-4180 field
                pos += 1
                @unescape_buf.clear
                while pos < line_len
                  b = line_ptr[pos]
                  if b == '"'.ord.to_u8
                    if pos + 1 < line_len && line_ptr[pos + 1] == '"'.ord.to_u8
                      @unescape_buf.write_byte('"'.ord.to_u8) if out_idx >= 0
                      pos += 2
                    else
                      pos += 1
                      break
                    end
                  else
                    @unescape_buf.write_byte(b) if out_idx >= 0
                    pos += 1
                  end
                end
                # Advance to delimiter or end of line
                while pos < line_len && line_ptr[pos] != delim
                  pos += 1
                end
                if out_idx >= 0
                  slice = @unescape_buf.to_slice
                  append_field(builders[out_idx], col_kinds[out_idx], slice.to_unsafe, slice.size)
                  seen[out_idx] = true
                end
              else
                # Unquoted fast path: scan directly to delimiter or EOL
                start = pos
                while pos < line_len && line_ptr[pos] != delim
                  pos += 1
                end
                if out_idx >= 0
                  append_field(builders[out_idx], col_kinds[out_idx], line_ptr + start, pos - start)
                  seen[out_idx] = true
                end
              end

              src_col += 1
              if pos < line_len && line_ptr[pos] == delim
                pos += 1
                # Trailing delimiter means another empty field follows
                if pos == line_len
                  if src_col <= max_src
                    o2 = col_map[src_col]
                    if o2 >= 0
                      append_null(builders[o2])
                      seen[o2] = true
                    end
                  end
                  break
                end
              else
                break
              end
            end

            # Append NULL for any projected columns missing on a short line
            num_out.times do |oi|
              append_null(builders[oi]) unless seen[oi]
            end

            row_count += 1
          end

          if row_count == 0
            builders.each(&.release)
            return nil
          end

          cols = Array(Columnar::ColumnArray).new(num_out)
          begin
            builders.each do |b|
              cols << b.finish
            end
            Columnar::RecordBatch.new(@schema, cols, row_count, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        rescue ex
          builders.each(&.release)
          raise ex
        end
      end

      @[AlwaysInline]
      private def append_null(builder : AnyBuilder) : Nil
        case builder
        when Columnar::PrimitiveArrayBuilder(Int64)   then builder.append_null
        when Columnar::PrimitiveArrayBuilder(Int32)   then builder.append_null
        when Columnar::PrimitiveArrayBuilder(Float64) then builder.append_null
        when Connectors::FastBooleanArrayBuilder      then builder.append_null
        when Columnar::Utf8ViewArrayBuilder           then builder.append_null
        end
      end

      @[AlwaysInline]
      private def append_field(
        builder : AnyBuilder,
        kind : ColKind,
        ptr : Pointer(UInt8),
        len : Int32,
      ) : Nil
        case kind
        when .utf8_view?
          b = builder.unsafe_as(Columnar::Utf8ViewArrayBuilder)
          if len == 0
            b.append_null
          else
            b.append_bytes(Slice.new(ptr, len))
          end
        when .int64?
          b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int64))
          s, l = trim_ascii(ptr, len)
          if l == 0
            b.append_null
          else
            b.append(Connectors::FastParse.parse_i64(s, l))
          end
        when .int32?
          b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Int32))
          s, l = trim_ascii(ptr, len)
          if l == 0
            b.append_null
          else
            b.append(Connectors::FastParse.parse_i64(s, l).to_i32)
          end
        when .float64?
          b = builder.unsafe_as(Columnar::PrimitiveArrayBuilder(Float64))
          s, l = trim_ascii(ptr, len)
          if l == 0
            b.append_null
          else
            b.append(Connectors::FastParse.parse_f64(s, l))
          end
        when .boolean?
          b = builder.unsafe_as(Connectors::FastBooleanArrayBuilder)
          s, l = trim_ascii(ptr, len)
          if l == 0
            b.append_null
          else
            parsed = Connectors::FastParse.parse_bool_strict?(s, l)
            if parsed.nil?
              raise CastError.new("Invalid boolean CSV value #{String.new(s, l).downcase.inspect}")
            end
            b.append(parsed)
          end
        end
      end

      @[AlwaysInline]
      private def trim_ascii(ptr : Pointer(UInt8), len : Int32) : {Pointer(UInt8), Int32}
        s = 0
        e = len
        while s < e && Connectors::FastParse.ascii_space?(ptr[s])
          s += 1
        end
        while e > s && Connectors::FastParse.ascii_space?(ptr[e - 1])
          e -= 1
        end
        {ptr + s, e - s}
      end
    end

    # Reopen `CsvScanExec` to use the zero-allocation streaming byte-slice CSV reader
    # whenever `querious-connectors` is loaded.
    class CsvScanExec
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        FastCsvBatchStream.new(
          @store,
          @path,
          @full_schema,
          @schema,
          @options,
          @projection,
          @fetch,
          context.memory_pool,
          context.cancellation,
        )
      end
    end
  end
end
