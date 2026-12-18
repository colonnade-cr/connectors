# querious-connectors

Zero-external-shard streaming connectors, multi-file partitioned `ListingTable`, fast CSV/NDJSON decoders, and Debezium CDC ingestion for Querious—combining Apache DataFusion's `ListingTable` / JSON data sources with Arroyo-style streaming CDC, SSE, and WebSocket connectors.

## Features

- **NDJSON / JSONL / JSON-array ingestion (`Session#register_ndjson`):** Schema inference with numeric type widening, multiline JSON, malformed-row handling (`on_error`), transparent Gzip/Zstd decompression (`ZstdReaderIO` / `ZstdWriterIO`), and live file tailing (`tail: true`).
- **Partitioned multi-file tables (`Session#register_listing`):** `ListingTable` discovers directories, prefixes, and globs over any `ObjectStore` with Hive `key=value/` partition extraction, partition pruning, and multi-partition parallel scanning.
- **Debezium CDC to streaming changelogs (`DebeziumCdcDecoder`, `CdcStreamTable`):** Decodes Debezium JSON envelopes (`c`/`u`/`d`/`r`) directly into `RecordBatch`es carrying `ChangelogOp` (`+I`, `-U`, `+U`, `-D`) sidecars for `EMIT CHANGES` queries and `MaterializedView`s.
- **Streaming transports (`stream_transports.cr`):** Built-in HTTP Server-Sent Events (SSE) and WebSocket streaming table sources.
- **High-throughput parsers:** Fast byte-level CSV (`csv_fast.cr`) and NDJSON (`ndjson_fast.cr`) decoders writing directly into off-GC columnar builders.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-connectors:
    github: querious-cr/connectors
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (for transparent Zstd decompression/compression).

## Quick Example

```crystal
require "querious-connectors"

session = Querious::Session.new
session.register_ndjson("events", "file:///data/events.ndjson.zst")
session.register_listing("logs", "file:///data/logs/", hive_partitioning: true)

batches = session.collect(session.sql("SELECT COUNT(*) FROM events"))
puts "Loaded #{batches.sum(&.row_count)} summary row(s)"
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
