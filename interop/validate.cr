require "json"
require "../src/querious-connectors"

include Querious
include Querious::Connectors

# ---------------------------------------------------------------------------
# Helpers & Assertions
# ---------------------------------------------------------------------------

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def approx_eq?(a : Float64?, b : Float64?, tol : Float64 = 1e-6) : Bool
  return true if a.nil? && b.nil?
  return false if a.nil? || b.nil?
  return true if a == b
  scale = Math.max(1.0, Math.max(a.abs, b.abs))
  (a - b).abs <= tol * scale
end

struct OrderRecord
  include JSON::Serializable

  getter id : Int64
  getter region : String
  getter amount : Float64?
  getter note : String?
  getter meta : String?

  def initialize(@id, @region, @amount, @note, @meta)
  end

  def approx_eq?(other : OrderRecord) : Bool
    @id == other.id &&
      @region == other.region &&
      ::approx_eq?(@amount, other.amount) &&
      @note == other.note &&
      @meta == other.meta
  end
end

struct DlqEntry
  getter offset : Int64
  getter raw : String
  getter reason : String

  def initialize(@offset, @raw, @reason)
  end
end

struct CheckpointState
  include JSON::Serializable

  getter committed_offset : Int64
  getter rows : Hash(String, OrderRecord)
  getter dlq_count : Int64
  getter tombstone_count : Int64

  def initialize(@committed_offset, @rows, @dlq_count, @tombstone_count)
  end
end

struct StreamRecord
  getter offset : Int64
  getter raw : String

  def initialize(@offset, @raw)
  end
end

struct DecodedMessage
  getter offset : Int64
  getter batch : Columnar::RecordBatch

  def initialize(@offset, @batch)
  end
end

# ---------------------------------------------------------------------------
# Debezium Envelope Classifier (Valid CDC vs Kafka Tombstone vs Poison Pill)
# ---------------------------------------------------------------------------
enum EventClass
  ValidCdc
  Tombstone
  MalformedJson
  MissingEnvelope
  TypePoison
end

def classify_and_decode_cdc(
  raw : String,
  schema : Columnar::Schema,
  pool : Columnar::MemoryPool,
) : {EventClass, Columnar::RecordBatch?, String?}
  stripped = raw.strip
  return {EventClass::MalformedJson, nil, "empty payload"} if stripped.empty?

  parsed = begin
    JSON.parse(stripped)
  rescue ex : JSON::ParseException
    return {EventClass::MalformedJson, nil, "JSON parse error: #{ex.message}"}
  end

  # Kafka tombstone: bare `null`
  return {EventClass::Tombstone, nil, nil} if parsed.raw.nil?

  root = parsed.as_h?
  return {EventClass::MissingEnvelope, nil, "top-level JSON is not an object"} unless root

  # Kafka Connect envelope tombstone: `{"schema": ..., "payload": null}`
  if root.has_key?("payload") && !root.has_key?("op")
    p = root["payload"]
    return {EventClass::Tombstone, nil, nil} if p.raw.nil?
    payload = p.as_h?
    return {EventClass::MissingEnvelope, nil, "envelope payload is not an object"} unless payload
  else
    payload = root
  end

  op_val = payload["op"]?
  op = op_val ? op_val.as_s? : nil
  return {EventClass::MissingEnvelope, nil, "missing or non-string Debezium 'op' field"} unless op

  case op
  when "c", "r"
    unless payload["after"]?.try(&.as_h?)
      return {EventClass::MissingEnvelope, nil, "Debezium '#{op}' event missing object 'after'"}
    end
  when "u"
    unless payload["after"]?.try(&.as_h?)
      return {EventClass::MissingEnvelope, nil, "Debezium 'u' event missing object 'after'"}
    end
    if (b = payload["before"]?) && !b.raw.nil? && !b.as_h?
      return {EventClass::MissingEnvelope, nil, "Debezium 'u' event has non-object 'before'"}
    end
  when "d"
    unless payload["before"]?.try(&.as_h?)
      return {EventClass::MissingEnvelope, nil, "Debezium 'd' event missing object 'before'"}
    end
  else
    return {EventClass::MissingEnvelope, nil, "unknown Debezium op '#{op}'"}
  end

  begin
    batch = DebeziumCdcDecoder.decode_event(raw, schema, pool)
    {EventClass::ValidCdc, batch, nil}
  rescue ex : CastError | Error | JSON::ParseException
    {EventClass::TypePoison, nil, "decode error: #{ex.message}"}
  end
end

# ---------------------------------------------------------------------------
# Seeded Debezium CDC Fuzzer Generator (600+ Events + Ground-Truth Hash Model)
# ---------------------------------------------------------------------------
def build_order_json_obj(
  rec : OrderRecord,
  include_optional : Bool,
  evolved_extra : Bool,
  nested_meta_obj : Bool,
) : String
  String.build do |io|
    io << %({"id":) << rec.id
    io << %(,"region":) << rec.region.to_json
    if amt = rec.amount
      io << %(,"amount":) << amt
    else
      io << %(,"amount":null)
    end
    if include_optional
      if n = rec.note
        io << %(,"note":) << n.to_json
      else
        io << %(,"note":null)
      end
      if m = rec.meta
        if nested_meta_obj
          # Emit real nested JSON object/array (NdjsonCodec serializes into Utf8View JSON!)
          io << %(,"meta":) << m
        else
          io << %(,"meta":) << m.to_json
        end
      else
        io << %(,"meta":null)
      end
    end
    if evolved_extra
      # Schema evolution: new upstream column not yet in target schema (must be ignored safely)
      io << %(,"schema_v2_priority":3,"extra_nested":{"flags":[true,false],"ver":"v2"})
    end
    io << '}'
  end
end

def generate_fuzzed_cdc_stream(
  total_events : Int32,
  seed : UInt64,
) : {Array(StreamRecord), Hash(Int64, OrderRecord), Int64, Int64, Int64, Array(String)}
  rng = Random.new(seed)
  regions = ["east", "west", "north", "south", "eu-central"]
  unicode_notes = [
    "plain-note",
    "café naïve résumé",
    "東京データ処理 🚀🔥",
    "line1\n\"quoted\"\\backslash\ttab",
    "€100 — Ω≈3.14",
    nil,
  ]

  events = Array(StreamRecord).new(total_events)
  truth = {} of Int64 => OrderRecord
  valid_cdc_json = [] of String
  next_id = 1_i64

  expected_valid = 0_i64
  expected_tombstones = 0_i64
  expected_dlq = 0_i64

  malformed_samples = [
    "{not valid json at all",
    %({"op":"c","after":{"id":1,"region":"east"),
    "<<<binary-garbage-poison>>>",
    "[1, 2, 3",
    "",
  ]

  missing_envelope_samples = [
    %({"unrelated":123,"status":"oops"}),
    %({"schema":{"type":"struct"},"payload":"string-not-object"}),
    %({"op":"c","before":null,"after":"not-an-object"}),
    %({"op":"d","before":null,"after":null}),
    %({"op":"u","before":{"id":1},"after":42}),
    %({"op":"x","after":{"id":1,"region":"east"}}),
    %([1,2,3]),
  ]

  type_poison_samples = [
    %({"op":"c","before":null,"after":{"id":"not-an-int64","region":"east","amount":10.0}}),
    %({"op":"c","before":null,"after":{"id":999999,"region":"east","amount":"not-a-float"}}),
    %({"payload":{"op":"r","before":null,"after":{"id":{"nested":"obj"},"region":"west","amount":5.0}}}),
  ]

  total_events.times do |idx|
    offset = idx.to_i64
    roll = rng.rand(100)

    # First 25 events are initial snapshot reads ("r") to populate state
    if idx < 25
      rid = next_id
      next_id += 1
      has_opt = idx >= 10 # Simulate schema evolution introducing optional fields!
      nested = has_opt && (idx % 2 == 0)
      meta_val = if !has_opt
                   nil
                 elsif nested
                   %({"tags":["snap","v#{idx % 3}"],"depth":#{idx % 5}})
                 else
                   "meta-str-#{idx}"
                 end
      note_val = has_opt ? unicode_notes[rng.rand(unicode_notes.size)] : nil
      amt_val = (idx % 6 == 0) ? nil : ((rng.rand(400) + 10).to_f64 + rng.rand(4) * 0.25)
      rec = OrderRecord.new(rid, regions[rng.rand(regions.size)], amt_val, note_val, meta_val)
      truth[rid] = rec

      obj_json = build_order_json_obj(rec, include_optional: has_opt, evolved_extra: idx >= 15, nested_meta_obj: nested)
      raw = if idx % 2 == 0
              %({"schema":{"type":"struct","name":"orders.Envelope"},"payload":{"op":"r","before":null,"after":#{obj_json},"ts_ms":#{1_700_000_000_000_i64 + idx}}})
            else
              %({"op":"r","before":null,"after":#{obj_json},"ts_ms":#{1_700_000_000_000_i64 + idx}})
            end
      events << StreamRecord.new(offset, raw)
      valid_cdc_json << raw
      expected_valid += 1
      next
    end

    if roll < 8
      # Malformed JSON poison pill -> DLQ
      raw = malformed_samples[rng.rand(malformed_samples.size)]
      events << StreamRecord.new(offset, raw)
      expected_dlq += 1
    elsif roll < 15
      # Missing-envelope / bad-structure poison pill -> DLQ
      raw = missing_envelope_samples[rng.rand(missing_envelope_samples.size)]
      events << StreamRecord.new(offset, raw)
      expected_dlq += 1
    elsif roll < 19
      # Type-mismatch poison pill -> DLQ
      raw = type_poison_samples[rng.rand(type_poison_samples.size)]
      events << StreamRecord.new(offset, raw)
      expected_dlq += 1
    elsif roll < 25
      # Kafka tombstone (bare null or enveloped payload: null) -> ignored cleanly, NOT DLQ
      raw = rng.rand(2) == 0 ? "null" : %({"schema":{"type":"struct"},"payload":null})
      events << StreamRecord.new(offset, raw)
      expected_tombstones += 1
    elsif roll < 52 || truth.empty?
      # Create ("c")
      rid = next_id
      next_id += 1
      has_opt = rng.rand(10) >= 2
      nested = has_opt && rng.rand(2) == 0
      meta_val = if !has_opt
                   nil
                 elsif nested
                   %({"src":"cdc","nested":{"seq":#{idx},"ok":true}})
                 else
                   "flat-#{idx}"
                 end
      note_val = has_opt ? unicode_notes[rng.rand(unicode_notes.size)] : nil
      amt_val = (rng.rand(7) == 0) ? nil : ((rng.rand(500) + 1).to_f64 + rng.rand(4) * 0.25)
      rec = OrderRecord.new(rid, regions[rng.rand(regions.size)], amt_val, note_val, meta_val)
      truth[rid] = rec

      obj_json = build_order_json_obj(rec, include_optional: has_opt, evolved_extra: rng.rand(2) == 0, nested_meta_obj: nested)
      raw = if rng.rand(2) == 0
              %({"schema":{"type":"struct"},"payload":{"op":"c","before":null,"after":#{obj_json},"ts_ms":#{1_700_000_000_000_i64 + idx}}})
            else
              %({"op":"c","before":null,"after":#{obj_json},"ts_ms":#{1_700_000_000_000_i64 + idx}})
            end
      events << StreamRecord.new(offset, raw)
      valid_cdc_json << raw
      expected_valid += 1
    elsif roll < 80
      # Update ("u") with full before + after (including cross-region moves and NULL flips!)
      keys = truth.keys.sort!
      rid = keys[rng.rand(keys.size)]
      old_rec = truth[rid]

      new_region = rng.rand(2) == 0 ? regions[rng.rand(regions.size)] : old_rec.region
      new_amt = (rng.rand(6) == 0) ? nil : ((rng.rand(500) + 1).to_f64 + rng.rand(4) * 0.25)
      new_note = unicode_notes[rng.rand(unicode_notes.size)]
      nested = rng.rand(2) == 0
      new_meta = nested ? %({"updated_at":#{idx},"emoji":"⚡"}) : (rng.rand(3) == 0 ? nil : "upd-#{idx}")
      new_rec = OrderRecord.new(rid, new_region, new_amt, new_note, new_meta)
      truth[rid] = new_rec

      old_was_nested = old_rec.meta.try(&.starts_with?('{')) || false
      before_json = build_order_json_obj(old_rec, include_optional: true, evolved_extra: false, nested_meta_obj: old_was_nested)
      after_json = build_order_json_obj(new_rec, include_optional: true, evolved_extra: rng.rand(2) == 0, nested_meta_obj: nested)
      raw = if rng.rand(2) == 0
              %({"schema":{"type":"struct"},"payload":{"op":"u","before":#{before_json},"after":#{after_json},"ts_ms":#{1_700_000_000_000_i64 + idx}}})
            else
              %({"op":"u","before":#{before_json},"after":#{after_json},"ts_ms":#{1_700_000_000_000_i64 + idx}})
            end
      events << StreamRecord.new(offset, raw)
      valid_cdc_json << raw
      expected_valid += 1
    else
      # Delete ("d")
      keys = truth.keys.sort!
      rid = keys[rng.rand(keys.size)]
      old_rec = truth.delete(rid).not_nil!

      old_was_nested = old_rec.meta.try(&.starts_with?('{')) || false
      before_json = build_order_json_obj(old_rec, include_optional: true, evolved_extra: false, nested_meta_obj: old_was_nested)
      raw = if rng.rand(2) == 0
              %({"schema":{"type":"struct"},"payload":{"op":"d","before":#{before_json},"after":null,"ts_ms":#{1_700_000_000_000_i64 + idx}}})
            else
              %({"op":"d","before":#{before_json},"after":null,"ts_ms":#{1_700_000_000_000_i64 + idx}})
            end
      events << StreamRecord.new(offset, raw)
      valid_cdc_json << raw
      expected_valid += 1
    end
  end

  {events, truth, expected_valid, expected_tombstones, expected_dlq, valid_cdc_json}
end

# ---------------------------------------------------------------------------
# Resilient CDC Consumer with DLQ, Bounded Backpressure, and ObjectStore Checkpointing
# ---------------------------------------------------------------------------
def apply_changelog_batch_to_state(
  batch : Columnar::RecordBatch,
  state : Hash(Int64, OrderRecord),
) : Nil
  ops = batch.ops.not_nil!
  ids = batch["id"].as(Columnar::Int64Array)
  regs = batch["region"].as(Columnar::Utf8ViewArray)
  amts = batch["amount"].as(Columnar::Float64Array)
  notes = batch["note"].as(Columnar::Utf8ViewArray)
  metas = batch["meta"].as(Columnar::Utf8ViewArray)

  batch.row_count.times do |r|
    op = ChangelogOp.from_value(ops.raw_value(r))
    rid = ids[r].not_nil!
    case op
    when ChangelogOp::Insert, ChangelogOp::UpdateAfter
      state[rid] = OrderRecord.new(
        id: rid,
        region: regs[r].not_nil!,
        amount: amts.null?(r) ? nil : amts[r],
        note: notes.null?(r) ? nil : notes[r],
        meta: metas.null?(r) ? nil : metas[r],
      )
    when ChangelogOp::Delete, ChangelogOp::UpdateBefore
      state.delete(rid)
    end
  end
end

def save_checkpoint(
  store : IOStore::MemoryObjectStore,
  key : String,
  committed_offset : Int64,
  state : Hash(Int64, OrderRecord),
  dlq_count : Int64,
  tombstone_count : Int64,
) : Nil
  str_rows = {} of String => OrderRecord
  state.each { |k, v| str_rows[k.to_s] = v }
  ckpt = CheckpointState.new(committed_offset, str_rows, dlq_count, tombstone_count)
  store.put(key, ckpt.to_json.to_slice)
end

def load_checkpoint(
  store : IOStore::MemoryObjectStore,
  key : String,
) : {Int64, Hash(Int64, OrderRecord), Int64, Int64}
  bytes = store.get(key)
  ckpt = CheckpointState.from_json(String.new(bytes))
  rows = {} of Int64 => OrderRecord
  ckpt.rows.each { |k, v| rows[k.to_i64] = v }
  {ckpt.committed_offset, rows, ckpt.dlq_count, ckpt.tombstone_count}
end

# ---------------------------------------------------------------------------
# Main Randomized Debezium CDC Fuzzer & Checkpoint/DLQ Validator
# ---------------------------------------------------------------------------

puts "=== querious-connectors Debezium CDC Fuzzer, Backpressure, DLQ & Checkpoint Validation ==="

pool = Columnar::MemoryPool.new
ctx = Fiber::ExecutionContext::Parallel.new("connectors-interop", maximum: 4)

orders_schema = Columnar::Schema.new([
  Columnar::Field.new("id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("region", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("amount", Columnar::DataType.float64, nullable: true),
  Columnar::Field.new("note", Columnar::DataType.utf8_view, nullable: true),
  Columnar::Field.new("meta", Columnar::DataType.utf8_view, nullable: true),
])

total_events = 650
events, expected_truth, expected_valid, expected_tombstones, expected_dlq, valid_cdc_json =
  generate_fuzzed_cdc_stream(total_events, seed: 20260403_u64)

puts "[1/4] Generated #{events.size} seeded Debezium CDC events (valid=#{expected_valid}, tombstones=#{expected_tombstones}, poison_pills=#{expected_dlq}, final_live_rows=#{expected_truth.size})."

# ---------------------------------------------------------------------------
# Phase 1: Bounded Backpressure + DLQ + Checkpoint + Simulated Crash & Resume!
# ---------------------------------------------------------------------------
ckpt_store = IOStore::MemoryObjectStore.new
ckpt_key = "checkpoints/orders_cdc.json"
checkpoint_interval = 100_i64
crash_at_offset = 347_i64 # Crash mid-batch AFTER checkpoint at offset 299 (48 uncommitted events!)

# Run 1: Process until simulated crash at offset 347, exercising bounded channel backpressure!
puts "[2/4] Running bounded-channel backpressure + DLQ pipeline until simulated crash at offset #{crash_at_offset}..."

run_pipeline = ->(start_offset : Int64, stop_after_offset : Int64?, initial_committed : Int64, state : Hash(Int64, OrderRecord), dlq : Array(DlqEntry), tombstone_count : Int64, slow_consumer : Bool) : {Int64, Int64, Int64, Int64, Int64} do
  # Tightly bounded channel (capacity = 4) to enforce real backpressure!
  bounded_ch = Channel(DecodedMessage?).new(4)
  in_flight = Atomic(Int32).new(0)
  max_in_flight = Atomic(Int32).new(0)
  backpressure_waits = Atomic(Int64).new(0_i64)
  processed_valid = 0_i64
  last_committed = initial_committed
  tombstones = tombstone_count
  producer_err : Exception? = nil
  producer_done = Channel(Nil).new(1)

  # Producer fiber: decodes events via DebeziumCdcDecoder, routes poison pills to DLQ,
  # and sends valid ChangelogOp batches through the bounded channel.
  spawn do
    begin
      events.each do |rec|
        next if rec.offset < start_offset
        break if stop_after_offset && rec.offset > stop_after_offset

        # Idempotency guard: never re-apply already committed offsets!
        if rec.offset <= initial_committed
          next
        end

        cls, batch, reason = classify_and_decode_cdc(rec.raw, orders_schema, pool)
        case cls
        when EventClass::ValidCdc
          b = batch.not_nil!
          # Detect backpressure when bounded channel is at capacity
          if in_flight.get >= 4
            backpressure_waits.add(1_i64)
          end
          cur = in_flight.add(1) + 1
          loop do
            prev = max_in_flight.get
            break if cur <= prev
            break if max_in_flight.compare_and_set(prev, cur)[1]
          end
          bounded_ch.send(DecodedMessage.new(rec.offset, b))
        when EventClass::Tombstone
          tombstones += 1
        when EventClass::MalformedJson, EventClass::MissingEnvelope, EventClass::TypePoison
          dlq << DlqEntry.new(rec.offset, rec.raw, reason || cls.to_s)
        end

        # Periodic checkpoint boundary trigger (aligned after draining prior valid events)
        if (rec.offset + 1) % checkpoint_interval == 0
          # Wait until consumer drains all earlier in-flight items via sentinel nil? No,
          # handle checkpointing on consumer side cleanly on offset boundaries!
        end
      end
    rescue ex
      producer_err = ex
    ensure
      bounded_ch.send(nil) rescue nil
      producer_done.send(nil)
    end
  end

  # Consumer fiber: deliberately slower to verify backpressure engages without drops/dups
  next_ckpt_boundary = ((initial_committed + 1) // checkpoint_interval + 1) * checkpoint_interval - 1
  consumed_offsets = Set(Int64).new

  while (msg = bounded_ch.receive)
    begin
      in_flight.sub(1)
      # Assert ZERO duplicate delivery within run!
      assert_true(!consumed_offsets.includes?(msg.offset), "Duplicate offset #{msg.offset} delivered!")
      consumed_offsets.add(msg.offset)

      apply_changelog_batch_to_state(msg.batch, state)
      processed_valid += 1

      # Slow down periodically so producer genuinely blocks on bounded_ch (cap=4)
      if slow_consumer && (processed_valid % 25 == 0)
        sleep 1.millisecond
      end

      # Persist checkpoint once consumer crosses each 100-event offset boundary
      while msg.offset >= next_ckpt_boundary
        # Only checkpoint up to msg.offset (all offsets <= msg.offset have been decoded or DLQ'd)
        save_checkpoint(ckpt_store, ckpt_key, msg.offset, state, dlq.size.to_i64, tombstones)
        last_committed = msg.offset
        next_ckpt_boundary += checkpoint_interval
      end
    ensure
      msg.batch.release
    end
  end

  producer_done.receive
  if err = producer_err
    raise err
  end

  {last_committed, processed_valid, tombstones, backpressure_waits.get, max_in_flight.get.to_i64}
end

# Run 1 (Pre-crash): offsets 0..347 -> checkpoints at ~99, ~199, ~299, then CRASHES at 347!
pre_crash_state = {} of Int64 => OrderRecord
pre_crash_dlq = [] of DlqEntry
committed_before_crash, pre_valid, pre_tomb, bp_waits, max_inflight =
  run_pipeline.call(0_i64, crash_at_offset, -1_i64, pre_crash_state, pre_crash_dlq, 0_i64, true)

assert_true(committed_before_crash >= 299_i64 && committed_before_crash < crash_at_offset,
  "Expected checkpoint between 299 and #{crash_at_offset}, got #{committed_before_crash}")
assert_true(bp_waits > 0_i64, "Expected bounded-channel backpressure to engage (waits=#{bp_waits})")
assert_true(max_inflight <= 6_i64, "Bounded channel capacity violated: max_in_flight=#{max_inflight}")
puts "      Pre-crash: committed_offset=#{committed_before_crash}, uncommitted_lost=#{crash_at_offset - committed_before_crash}, backpressure_waits=#{bp_waits}, max_in_flight=#{max_inflight}."

# Simulate hard crash: discard in-memory state completely, reload ONLY from ObjectStore checkpoint!
puts "[3/4] Simulating crash/restart -> restoring checkpoint at offset #{committed_before_crash} and resuming (with duplicate-offset replay test)..."
restored_offset, restored_state, restored_dlq_count, restored_tombstones = load_checkpoint(ckpt_store, ckpt_key)
assert_true(restored_offset == committed_before_crash, "Restored offset mismatch")

# Intentionally start replay 20 offsets BEFORE restored_offset to prove exact-once idempotency
# (offsets <= restored_offset MUST be skipped without double-applying or duplicating DLQ entries)!
replay_start = Math.max(0_i64, restored_offset - 20_i64)
post_crash_dlq = [] of DlqEntry
final_committed, post_valid, final_tombstones, _bp2, _max2 =
  run_pipeline.call(replay_start, nil, restored_offset, restored_state, post_crash_dlq, restored_tombstones, false)

# Verify exact-once final state equivalence against ground-truth Hash model!
assert_true(
  restored_state.size == expected_truth.size,
  "Final state row count mismatch after crash+resume: expected=#{expected_truth.size}, actual=#{restored_state.size}"
)
expected_truth.each do |rid, exp_rec|
  act_rec = restored_state[rid]?
  assert_true(!act_rec.nil?, "Missing order id=#{rid} after crash+resume!")
  assert_true(
    act_rec.not_nil!.approx_eq?(exp_rec),
    "Order mismatch for id=#{rid}:\n  expected=#{exp_rec.inspect}\n  actual=  #{act_rec.inspect}"
  )
end

# Also run a clean single-pass full DLQ + tombstone count check over all 650 events to verify exact DLQ/tombstone totals
full_dlq = [] of DlqEntry
full_state = {} of Int64 => OrderRecord
_, full_valid, full_tombstones, _, _ =
  run_pipeline.call(0_i64, nil, -1_i64, full_state, full_dlq, 0_i64, false)

assert_true(full_valid == expected_valid, "Expected #{expected_valid} valid CDC events, decoded #{full_valid}")
assert_true(full_tombstones == expected_tombstones, "Expected #{expected_tombstones} tombstones, got #{full_tombstones}")
assert_true(full_dlq.size.to_i64 == expected_dlq, "Expected #{expected_dlq} DLQ poison pills, got #{full_dlq.size}")
assert_true(full_state.size == expected_truth.size, "Full single-pass state size mismatch")
puts "      Crash+resume state matched 100% (#{restored_state.size} live rows, Unicode & nested JSON intact, DLQ=#{full_dlq.size}, tombstones=#{full_tombstones})."

# ---------------------------------------------------------------------------
# Phase 2: End-to-End CdcStreamTable -> SQL EMIT CHANGES -> MaterializedView
#          + NdjsonTable(on_error: :skip) verification
# ---------------------------------------------------------------------------
puts "[4/4] Verifying CdcStreamTable -> SQL GROUP BY EMIT CHANGES -> MaterializedView & NdjsonTable(on_error: :skip)..."

# Compute expected grouped aggregates from reference Hash model
expected_by_region = {} of String => {Int64, Float64?, Float64?, Float64?}
expected_truth.each_value do |rec|
  cnt, sum_v, min_v, max_v = expected_by_region[rec.region]? || {0_i64, nil, nil, nil}
  cnt += 1
  if a = rec.amount
    sum_v = (sum_v || 0.0) + a
    min_v = min_v.nil? ? a : Math.min(min_v, a)
    max_v = max_v.nil? ? a : Math.max(max_v, a)
  end
  expected_by_region[rec.region] = {cnt, sum_v, min_v, max_v}
end

# Stream ALL valid Debezium CDC events through CdcStreamTable (bounded channel cap=8) into SQL EMIT CHANGES!
cdc_sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
cdc_ch = Channel(String).new(8)
cdc_sess.register_table("cdc_orders", CdcStreamTable.new(orders_schema, cdc_ch, batch_size: 4))

ctx.spawn do
  valid_cdc_json.each { |raw| cdc_ch.send(raw) }
  cdc_ch.close
end

mv_sql = <<-SQL
  SELECT region, COUNT(*) AS cnt, SUM(amount) AS total, MIN(amount) AS min_amt, MAX(amount) AS max_amt
  FROM cdc_orders
  GROUP BY region
  EMIT CHANGES
SQL

mv_stream = cdc_sess.execute_stream(cdc_sess.sql(mv_sql))
mv = MaterializedView.new(mv_stream.schema)
mv.consume(mv_stream)

assert_true(
  mv.row_count == expected_by_region.size.to_i64,
  "MaterializedView group count mismatch: expected=#{expected_by_region.size}, actual=#{mv.row_count}"
)
mv.rows.each do |row|
  reg = row["region"].as(String)
  exp = expected_by_region[reg]?
  assert_true(!exp.nil?, "Unexpected region '#{reg}' in MaterializedView!")
  exp_cnt, exp_sum, exp_min, exp_max = exp.not_nil!
  assert_true(row["cnt"].as(Int64) == exp_cnt, "Region #{reg} COUNT mismatch: expected=#{exp_cnt}, actual=#{row["cnt"]}")
  assert_true(approx_eq?(row["total"].as(Float64?), exp_sum), "Region #{reg} SUM mismatch: expected=#{exp_sum}, actual=#{row["total"]}")
  assert_true(approx_eq?(row["min_amt"].as(Float64?), exp_min), "Region #{reg} MIN mismatch: expected=#{exp_min}, actual=#{row["min_amt"]}")
  assert_true(approx_eq?(row["max_amt"].as(Float64?), exp_max), "Region #{reg} MAX mismatch: expected=#{exp_max}, actual=#{row["max_amt"]}")
end

# Also exercise NdjsonTable(on_error: :skip) on a mix of valid + malformed NDJSON rows
ndjson_store = IOStore::MemoryObjectStore.new
ndjson_lines = String.build do |io|
  io.puts %({"id":1,"region":"east","amount":12.5,"note":"café 🚀","meta":{"k":1}})
  io.puts "{broken json poison 1"
  io.puts %({"id":2,"region":"west","amount":null,"note":"ok"})
  io.puts "{broken json poison 2"
  io.puts %({"id":3,"region":"north","amount":99.25})
end
ndjson_store.put("mixed.ndjson", ndjson_lines.to_slice)
ndjson_sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
ndjson_sess.register_table("mixed", NdjsonTable.new(ndjson_store, "mixed.ndjson", schema: orders_schema, on_error: :skip, max_errors: 5_i64))
ndjson_batches = ndjson_sess.collect(ndjson_sess.sql("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM mixed"))
begin
  assert_true(ndjson_batches.size == 1, "Expected 1 aggregate batch from NdjsonTable")
  assert_true(ndjson_batches[0]["cnt"].as(Columnar::Int64Array)[0] == 3_i64, "NdjsonTable on_error: :skip row count mismatch")
  assert_true(approx_eq?(ndjson_batches[0]["total"].as(Columnar::Float64Array)[0], 111.75), "NdjsonTable on_error: :skip sum mismatch")
ensure
  ndjson_batches.each(&.release)
end

Fiber.yield
assert_true(pool.used_bytes == 0_i64, "MemoryPool leak detected in querious-connectors: #{pool.used_bytes} bytes!")

puts "=== PASS: querious-connectors (#{total_events} fuzzed CDC events, DLQ=#{expected_dlq}, tombstones=#{expected_tombstones}, crash+resume exact-once, EMIT CHANGES MV matched, 0 MemoryPool leaks) ==="
