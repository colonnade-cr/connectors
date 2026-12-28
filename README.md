# colonnade-connectors

Streaming connectors, multi-file partitioned `ListingTable`, fast CSV/NDJSON decoders, and Debezium CDC ingestion for Colonnade—combining Apache DataFusion's `ListingTable` / JSON data sources with Arroyo-style streaming CDC, SSE, and WebSocket connectors.

Built on [`colonnade-cr/engine`](https://github.com/colonnade-cr/engine) with Crystal stdlib HTTP/WebSocket/Gzip support and transparent Zstd streaming via [`compress-cr/zstd`](https://github.com/compress-cr/zstd) (`libzstd`).

## Features

- **NDJSON / JSONL / JSON-array ingestion (`Session#register_ndjson`, `NdjsonTable`, `NdjsonCodec`, `NdjsonSink`):** Schema inference with numeric type widening, multiline JSON, malformed-row handling (`on_error: :fail | :skip`), transparent Gzip/Zstd decompression (`ZstdReaderIO` / `ZstdWriterIO`), and live file tailing (`tail: true`).
- **Partitioned multi-file tables (`Session#register_listing`, `ListingTable`):** Discovers directories, prefixes, and globs (`*`, `**`, `?`) over any `IOStore::ObjectStore` with Hive `key=value/` partition extraction, partition pruning, and multi-partition parallel scanning.
- **Debezium CDC to streaming changelogs (`DebeziumCdcDecoder`, `CdcStreamTable`):** Decodes Debezium JSON envelopes (`c`/`u`/`d`/`r`) directly into `Arrow::RecordBatch`es carrying `ChangelogOp` (`+I`, `-U`, `+U`, `-D`) sidecars for `EMIT CHANGES` queries and `MaterializedView`s.
- **Streaming transports (`SseSourceTable`, `WebSocketSourceTable`):** Built-in HTTP Server-Sent Events (SSE) with automatic reconnect + `Last-Event-ID` tracking and WebSocket streaming table sources supporting both plain JSON and Debezium CDC payloads.
- **High-throughput parsers (`FastCsvBatchStream`, `FastNdjsonBatchBuilder`, `FastNdjsonBatchStream`):** Zero-allocation byte-slice CSV (RFC 4180 multiline quoted fields) and NDJSON decoders writing directly into off-GC Arrow columnar builders.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-connectors:
    github: colonnade-cr/connectors
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (for transparent Zstd decompression/compression via `compress-cr/zstd`).

## Quick Example

```crystal
require "colonnade-connectors"

session = Colonnade::Session.new

# Register an in-memory object store with sample NDJSON data
store = Colonnade::IOStore::InMemoryObjectStore.new
store.put("events.ndjson", %({"id":1,"kind":"click"}\n{"id":2,"kind":"view"}\n).to_slice)
session.register_object_store("mem://", store)

session.register_ndjson("events", "mem://events.ndjson")

batches = session.collect(session.sql("SELECT COUNT(*) AS total FROM events"))
puts "Loaded #{batches.sum(&.row_count)} summary row(s)"
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
