require "compress/gzip"
require "querious-engine"

module Querious
  module IOFormat
    # Transparent file compression codec for CSV, NDJSON, and ListingTable readers/writers.
    enum FileCompression : UInt8
      # Auto-detect from file extension (`.gz`/`.gzip` -> Gzip, `.zst`/`.zstd` -> Zstd, else None).
      Auto = 0
      None = 1
      Gzip = 2
      Zstd = 3

      def resolve(path : String) : FileCompression
        return self unless auto?
        lower = path.downcase
        if lower.ends_with?(".gz") || lower.ends_with?(".gzip")
          Gzip
        elsif lower.ends_with?(".zst") || lower.ends_with?(".zstd")
          Zstd
        else
          None
        end
      end
    end
  end

  module Connectors
    alias FileCompression = IOFormat::FileCompression

    @[Link("zstd", pkg_config: "libzstd")]
    lib LibConnectorZstd
      alias DStream = Void*
      alias CStream = Void*

      struct InBuffer
        src : Void*
        size : LibC::SizeT
        pos : LibC::SizeT
      end

      struct OutBuffer
        dst : Void*
        size : LibC::SizeT
        pos : LibC::SizeT
      end

      fun create_dstream = ZSTD_createDStream : DStream
      fun init_dstream = ZSTD_initDStream(zds : DStream) : LibC::SizeT
      fun free_dstream = ZSTD_freeDStream(zds : DStream) : LibC::SizeT
      fun decompress_stream = ZSTD_decompressStream(zds : DStream, output : Void*, input : Void*) : LibC::SizeT
      fun dstream_in_size = ZSTD_DStreamInSize : LibC::SizeT

      fun create_cstream = ZSTD_createCStream : CStream
      fun init_cstream = ZSTD_initCStream(zcs : CStream, compression_level : LibC::Int) : LibC::SizeT
      fun free_cstream = ZSTD_freeCStream(zcs : CStream) : LibC::SizeT
      fun compress_stream = ZSTD_compressStream(zcs : CStream, output : Void*, input : Void*) : LibC::SizeT
      fun end_stream = ZSTD_endStream(zcs : CStream, output : Void*) : LibC::SizeT
      fun cstream_out_size = ZSTD_CStreamOutSize : LibC::SizeT

      fun is_error = ZSTD_isError(code : LibC::SizeT) : LibC::UInt
      fun get_error_name = ZSTD_getErrorName(code : LibC::SizeT) : LibC::Char*
    end

    # Streaming Zstd decompressor `IO` wrapping any readable `IO`.
    class ZstdReaderIO < IO
      @io : IO
      @sync_close : Bool
      @dstream : LibConnectorZstd::DStream
      @in_buf : Bytes
      @in_pos : Int32 = 0
      @in_len : Int32 = 0
      @eof : Bool = false
      @closed : Bool = false

      def initialize(@io : IO, @sync_close : Bool = true)
        @dstream = LibConnectorZstd.create_dstream
        raise Error.new("Failed to create ZSTD_DStream") if @dstream.null?
        rc = LibConnectorZstd.init_dstream(@dstream)
        if LibConnectorZstd.is_error(rc) != 0
          LibConnectorZstd.free_dstream(@dstream)
          raise Error.new("ZSTD_initDStream failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
        end
        in_sz = Math.max(LibConnectorZstd.dstream_in_size.to_i32, 16_384)
        @in_buf = Bytes.new(in_sz)
      end

      def read(slice : Bytes) : Int32
        check_open
        return 0 if slice.empty? || @eof

        out_buf = LibConnectorZstd::OutBuffer.new(
          dst: slice.to_unsafe.as(Void*),
          size: LibC::SizeT.new(slice.size),
          pos: LibC::SizeT.new(0),
        )

        loop do
          if @in_pos >= @in_len
            n = @io.read(@in_buf)
            if n == 0
              @eof = true
              break
            end
            @in_pos = 0
            @in_len = n
          end

          in_buf = LibConnectorZstd::InBuffer.new(
            src: @in_buf.to_unsafe.as(Void*),
            size: LibC::SizeT.new(@in_len),
            pos: LibC::SizeT.new(@in_pos),
          )

          rc = LibConnectorZstd.decompress_stream(@dstream, pointerof(out_buf).as(Void*), pointerof(in_buf).as(Void*))
          if LibConnectorZstd.is_error(rc) != 0
            raise Error.new("Zstd stream decompression failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
          end
          @in_pos = in_buf.pos.to_i32

          break if out_buf.pos > 0
          # If frame finished (`rc == 0`) and input exhausted, check if another concatenated frame follows
          if rc == 0 && @in_pos >= @in_len
            n = @io.read(@in_buf)
            if n == 0
              @eof = true
              break
            end
            @in_pos = 0
            @in_len = n
          end
        end

        out_buf.pos.to_i32
      end

      def write(slice : Bytes) : Nil
        raise IO::Error.new("ZstdReaderIO is read-only")
      end

      def closed? : Bool
        @closed
      end

      def close : Nil
        return if @closed
        @closed = true
        LibConnectorZstd.free_dstream(@dstream)
        @io.close if @sync_close
      end

      def finalize
        return if @closed
        @closed = true
        LibConnectorZstd.free_dstream(@dstream)
      end
    end

    # Streaming Zstd compressor `IO` wrapping any writable `IO`.
    class ZstdWriterIO < IO
      @io : IO
      @sync_close : Bool
      @cstream : LibConnectorZstd::CStream
      @out_buf : Bytes
      @closed : Bool = false

      def initialize(@io : IO, level : Int32 = 3, @sync_close : Bool = false)
        @cstream = LibConnectorZstd.create_cstream
        raise Error.new("Failed to create ZSTD_CStream") if @cstream.null?
        rc = LibConnectorZstd.init_cstream(@cstream, level)
        if LibConnectorZstd.is_error(rc) != 0
          LibConnectorZstd.free_cstream(@cstream)
          raise Error.new("ZSTD_initCStream failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
        end
        out_sz = Math.max(LibConnectorZstd.cstream_out_size.to_i32, 16_384)
        @out_buf = Bytes.new(out_sz)
      end

      def read(slice : Bytes) : Int32
        raise IO::Error.new("ZstdWriterIO is write-only")
      end

      def write(slice : Bytes) : Nil
        check_open
        return if slice.empty?

        in_buf = LibConnectorZstd::InBuffer.new(
          src: slice.to_unsafe.as(Void*),
          size: LibC::SizeT.new(slice.size),
          pos: LibC::SizeT.new(0),
        )

        while in_buf.pos < in_buf.size
          out_buf = LibConnectorZstd::OutBuffer.new(
            dst: @out_buf.to_unsafe.as(Void*),
            size: LibC::SizeT.new(@out_buf.size),
            pos: LibC::SizeT.new(0),
          )
          rc = LibConnectorZstd.compress_stream(@cstream, pointerof(out_buf).as(Void*), pointerof(in_buf).as(Void*))
          if LibConnectorZstd.is_error(rc) != 0
            raise Error.new("Zstd stream compression failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
          end
          @io.write(@out_buf[0, out_buf.pos.to_i32]) if out_buf.pos > 0
        end
      end

      def closed? : Bool
        @closed
      end

      def close : Nil
        return if @closed
        @closed = true
        begin
          loop do
            out_buf = LibConnectorZstd::OutBuffer.new(
              dst: @out_buf.to_unsafe.as(Void*),
              size: LibC::SizeT.new(@out_buf.size),
              pos: LibC::SizeT.new(0),
            )
            rem = LibConnectorZstd.end_stream(@cstream, pointerof(out_buf).as(Void*))
            if LibConnectorZstd.is_error(rem) != 0
              raise Error.new("Zstd endStream failed: #{String.new(LibConnectorZstd.get_error_name(rem))}")
            end
            @io.write(@out_buf[0, out_buf.pos.to_i32]) if out_buf.pos > 0
            break if rem == 0
          end
        ensure
          LibConnectorZstd.free_cstream(@cstream)
          @io.close if @sync_close
        end
      end

      def finalize
        return if @closed
        @closed = true
        LibConnectorZstd.free_cstream(@cstream)
      end
    end

    # Transparent Gzip / Zstd reader & writer helpers.
    module CompressionIO
      extend self

      def open_read_io(
        store : IOStore::ObjectStore,
        path : String,
        compression : FileCompression = FileCompression::Auto,
      ) : IO
        raw_io = store.open_read_io(path)
        begin
          wrap_reader(raw_io, path, compression, sync_close: true)
        rescue ex
          raw_io.close rescue nil
          raise ex
        end
      end

      def wrap_reader(
        io : IO,
        path : String = "",
        compression : FileCompression = FileCompression::Auto,
        sync_close : Bool = false,
      ) : IO
        eff = compression.resolve(path)
        case eff
        when .none?
          io
        when .gzip?
          Compress::Gzip::Reader.new(io, sync_close: sync_close)
        when .zstd?
          ZstdReaderIO.new(io, sync_close: sync_close)
        else
          io
        end
      end

      def with_reader(
        store : IOStore::ObjectStore,
        path : String,
        compression : FileCompression = FileCompression::Auto,
        &block : IO -> T
      ) : T forall T
        io = open_read_io(store, path, compression)
        begin
          yield io
        ensure
          io.close rescue nil
        end
      end

      def with_writer(
        io : IO,
        path : String = "",
        compression : FileCompression = FileCompression::Auto,
        &block : IO -> T
      ) : T forall T
        eff = compression.resolve(path)
        case eff
        when .none?
          yield io
        when .gzip?
          Compress::Gzip::Writer.open(io, sync_close: false) { |gz| yield gz }
        when .zstd?
          zw = ZstdWriterIO.new(io, sync_close: false)
          begin
            yield zw
          ensure
            zw.close
          end
        else
          yield io
        end
      end
    end
  end
end
