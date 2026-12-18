require "querious-engine"
require "./querious/connectors/compression"
require "./querious/connectors/csv_fast"
require "./querious/connectors/ndjson"
require "./querious/connectors/listing_table"
require "./querious/connectors/cdc"
require "./querious/connectors/stream_transports"

module Querious
  class Session
    # Registers an NDJSON / JSONL / JSON-array table at `uri` (supports schema inference,
    # transparent Gzip/Zstd decompression, multiline JSON, malformed-row handling, and
    # optional streaming file tailing).
    def register_ndjson(
      name : String,
      uri : String,
      schema : Columnar::Schema? = nil,
      batch_size : Int32 = 8_192,
      tail : Bool = false,
      compression : Connectors::FileCompression = Connectors::FileCompression::Auto,
      multiline : Bool = false,
      on_error : Symbol = :fail,
      max_errors : Int64? = nil,
    ) : Connectors::NdjsonTable
      store, path = @object_stores.resolve(uri)
      tbl = Connectors::NdjsonTable.new(
        store,
        path,
        schema: schema,
        batch_size: batch_size,
        tail: tail,
        compression: compression,
        multiline: multiline,
        on_error: on_error,
        max_errors: max_errors,
      )
      register_table(name, tbl)
      tbl
    end

    # Registers a multi-file `ListingTable` over a directory, prefix, or glob `uri`
    # with Hive `key=value/` partition extraction & pruning, transparent Gzip/Zstd
    # decompression, and multi-partition parallel scanning.
    def register_listing(
      name : String,
      uri : String,
      format : Connectors::ListingFormat = Connectors::ListingFormat::Auto,
      schema : Columnar::Schema? = nil,
      partition_columns : Array({String, Columnar::DataType})? = nil,
      hive_partitioning : Bool = true,
      csv_options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
      batch_size : Int32 = 8_192,
      compression : Connectors::FileCompression = Connectors::FileCompression::Auto,
      multiline : Bool = false,
      on_error : Symbol = :fail,
      max_errors : Int64? = nil,
    ) : Connectors::ListingTable
      store, path = @object_stores.resolve(uri)
      tbl = Connectors::ListingTable.new(
        store,
        path,
        format: format,
        schema: schema,
        partition_columns: partition_columns,
        hive_partitioning: hive_partitioning,
        csv_options: csv_options,
        batch_size: batch_size,
        compression: compression,
        multiline: multiline,
        on_error: on_error,
        max_errors: max_errors,
      )
      register_table(name, tbl)
      tbl
    end
  end
end
