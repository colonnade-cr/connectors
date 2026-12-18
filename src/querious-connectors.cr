require "querious-engine"
require "./querious/connectors/csv_fast"
require "./querious/connectors/ndjson"
require "./querious/connectors/cdc"
require "./querious/connectors/stream_transports"

module Querious
  class Session
    # Registers an NDJSON / JSONL table at `uri` (supports schema inference and
    # optional streaming file tailing).
    def register_ndjson(
      name : String,
      uri : String,
      schema : Columnar::Schema? = nil,
      batch_size : Int32 = 8_192,
      tail : Bool = false,
    ) : Connectors::NdjsonTable
      store, path = @object_stores.resolve(uri)
      tbl = Connectors::NdjsonTable.new(store, path, schema: schema, batch_size: batch_size, tail: tail)
      register_table(name, tbl)
      tbl
    end
  end
end
