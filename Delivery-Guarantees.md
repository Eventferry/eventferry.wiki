<!-- moved-to-docs -->
> 📖 **This page has moved to the eventferry docs site:** [sametgoktepe.github.io/eventferry/delivery-guarantees](https://sametgoktepe.github.io/eventferry/delivery-guarantees)

What eventferry promises end-to-end, where each guarantee is enforced, and which neighboring patterns it deliberately doesn't implement. Read this before [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling) (which details the *response* to failures) and [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos) (which details exactly-once on the Kafka side).

---

## The contract

eventferry gives you **at-least-once delivery** from a committed database write to a Kafka broker ack, with **strict per-aggregate ordering** preserved across retries, and **no duplicate publishes** when paired with the idempotent producer (the default).

Two consequences:

1. **No event is ever lost** as long as the database write committed.
2. **Some events may be re-delivered** during failure recovery. Consumers must be idempotent (de-dupe on event id or use `read_committed` + transactional producer for cross-record atomicity).

That's it. Anything outside this contract — synchronous publish-then-commit, queue-first-then-DB, durable-log-as-outbox — is a different pattern with different trade-offs. See [§ Patterns we don't implement](#patterns-we-dont-implement).

---

## The four guarantees in the pipeline

eventferry's reliability story is **four independent guarantees** chained together. Break any one and the contract falls apart.

```
[1] DB write + outbox row     →  atomic via your DB transaction
[2] outbox row → claim        →  no double-claim via SKIP LOCKED / READPAST
[3] claim → publish           →  retry + classify + DLQ via errorKind
[4] publish → broker ack      →  acks=all, idempotent producer, optional EOS
```

### [1] Atomic write of business data + outbox row

The outbox row goes into the **same database transaction** as your business write. Either both commit or both roll back. This is the only way to avoid the dual-write bug.

```ts
await pool.query("BEGIN");
try {
  await pool.query("INSERT INTO orders (...) VALUES (...)");
  await store.append(
    { topic: "orders.created", key: orderId, value: orderPayload },
    pool,                                  // ← same connection / tx
  );
  await pool.query("COMMIT");
} catch (e) {
  await pool.query("ROLLBACK");
  throw e;
}
```

The `OutboxStore<Tx>` interface is generic over the transaction handle for exactly this reason — see [Core Concepts](https://sametgoktepe.github.io/eventferry/transactional-outbox-nodejs) §`OutboxStore<Tx>`.

**Failure mode:** application crashes after the `INSERT` but before `COMMIT`. The DB rolls both back. No outbox row, no business data — consistent. No event published, no orphaned state — consistent.

### [2] At-most-one relay claims a row

The relay's `claimBatch` uses engine-specific locking so two concurrent relayers never claim the same row:

- **Postgres** — `SELECT ... FOR UPDATE SKIP LOCKED`
- **MySQL / MariaDB** — `SELECT ... FOR UPDATE SKIP LOCKED` (8.0.1+ / 10.6+)
- **SQL Server** — `WITH (READCOMMITTEDLOCK, READPAST, UPDLOCK, ROWLOCK)`

See the per-adapter pages ([Postgres Adapter](https://sametgoktepe.github.io/eventferry/postgres-to-kafka), [MySQL Adapter](https://sametgoktepe.github.io/eventferry/mysql-binlog-to-kafka), [MSSQL Adapter](https://sametgoktepe.github.io/eventferry/sql-server-cdc-to-kafka)) for the exact SQL and the gotchas (RCSI on SQL Server, page-lock escalation without `ROWLOCK`, MySQL 5.7 fallback).

**Failure mode:** relay crashes after claiming a row but before publishing. The `claimed_at` timestamp ages past the reaper threshold (default 30s); the reaper releases the claim and the next relay tick picks it up. **Strict per-aggregate ordering is preserved** because the reaper only releases rows whose aggregate has no `done` successors in flight.

### [3] Publish — retry with classification, then DLQ

Every publish attempt produces a `PublishResult` with an `errorKind`. The relay reads `errorKind` to decide: retry / requeue / DLQ. Full taxonomy in [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling):

- `retriable` → backoff + retry up to `maxAttempts`
- `backpressure` → requeue **without** burning a retry attempt
- `quota` → retry with `quotaMultiplier × backoff` (default 5x)
- `fenced` → see [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos)
- `fatal` / `poison` → straight to DLQ

**Failure mode:** publish keeps failing past `maxAttempts`. Row moves to `dead` status, lands in DLQ. The DB write stays committed. **A failed publish never corrupts the source-of-truth.** Operator decides whether to replay from DLQ or accept the loss — see [Dead-Letter Queue](https://sametgoktepe.github.io/eventferry/dead-letter-queue).

### [4] Broker acks the write

`acks: -1` is the default. The publisher waits for **all in-sync replicas** to acknowledge before marking the publish successful. Combined with the **idempotent producer** (also default), Kafka dedups on `(producerId, partition, sequence)` so a retried publish doesn't double-write on the wire.

```ts
new KafkaPublisher({
  brokers,
  acks: -1,                                // default — strongest durability
  idempotent: true,                        // default — broker-side dedup
});
```

`acks: 0` (fire-and-forget) is documented as **incompatible with the outbox pattern** — the relay would mark rows `done` without proof the broker accepted them. The publisher accepts it but the docs flag it as a misconfiguration. See [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos) §`acks` and durability.

For cross-record atomicity (5 records or none on the consumer side), opt into the **transactional producer** — see [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos).

---

## What at-least-once means for consumers

eventferry's contract ends at broker ack. The consumer side has the final responsibility to deduplicate.

Two equally valid ways:

### Option A — consumer-side de-dup on event id

Each outbox row carries a unique id (`bigint` identity or UUID, depending on adapter). The relay propagates it as a Kafka header (`x-eventferry-event-id` by default). The consumer keeps a "seen ids" table — typically the last N hours of ids in Redis, Postgres, or a Kafka compacted topic.

```ts
const seen = await redis.set(
  `seen:${event.id}`,
  "1",
  "NX",
  "EX",
  3600,
);
if (!seen) return;                         // duplicate, skip
await processEvent(event);
```

This is the **default** for at-least-once consumers in distributed systems literature.

### Option B — `read_committed` + transactional producer

Pair the transactional producer ([Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos)) on the publish side with `isolation.level=read_committed` on the consumer side. Consumers only see events from **committed** Kafka transactions — partial batches are invisible.

This gives you cross-record atomicity (a batch is visible all-or-nothing) but **does not eliminate duplicates** from publish-side retries. You still need de-dup at the consumer for the strict exactly-once contract.

See [Consuming Events](https://sametgoktepe.github.io/eventferry/consuming-events) for the consumer-side code.

---

## Strict per-aggregate ordering

The outbox writes are inserted in the order your application calls `append`. The relay's claim pass uses `ORDER BY id ASC` per aggregate, so:

- Events from the **same aggregate** (e.g. all events for `order_id=42`) are published to Kafka in the order they were inserted.
- Events across **different aggregates** can interleave — the relay claims in parallel, the broker assigns partition offsets independently per partition.

Use the aggregate id as the Kafka **key**. Kafka guarantees per-partition ordering and routes the same key to the same partition. Combined with eventferry's claim-pass ordering, the consumer sees events for a single aggregate in commit order.

```ts
await store.append(
  {
    topic: "orders.events",
    key: order.id,                         // ← partition routing key
    value: { type: "order.created", id: order.id, ... },
  },
  tx,
);
```

The reaper preserves this: a failed/orphaned row at the head of an aggregate **blocks subsequent rows of the same aggregate** until it succeeds or moves to `dead`. Other aggregates are unaffected.

---

## Patterns we don't implement

Some teams ask for alternative delivery strategies. Here's an honest map of the asks and why eventferry doesn't implement them:

### "Publish-then-commit" (synchronous publish inside the DB transaction)

> Publish to Kafka first, commit DB only if publish succeeds.

This is **not the outbox pattern** — it's a 2-phase commit between Kafka and the DB without the coordinator. The wire-level race: publish acks at the broker, DB commit fails (network blip, deadlock, constraint violation). You have a published event for state that doesn't exist.

Some industry implementations (e.g. Spring's `KafkaTransactionManager`) make this work by chaining XA-style transaction managers, but Kafka isn't a true XA participant. The semantics are best-effort, not atomic.

eventferry stays on the outbox side of this line because the outbox is **deterministic**: the DB transaction is the single source of truth, and the relay's job is to faithfully propagate it.

### "Queue-first, then DB"

> Write to Kafka first, then write to the DB.

If the Kafka publish succeeds and the DB write fails, you have a "ghost event": consumers see and react to state that doesn't exist. Compensation requires sagas, which is a much heavier pattern.

This is **only correct** in event-sourcing systems where Kafka is the actual source of truth and the DB is a downstream projection — a different architectural paradigm, not an outbox toolkit's job.

### "Durable file log → publish" (disk WAL as outbox)

> Write to a local append-only log on disk, replay to Kafka on recovery.

The `OutboxStore<Tx>` interface is storage-agnostic — somebody *could* write a `FilesystemStore` implementation. eventferry deliberately doesn't ship one because:

- Replication and leader election (for HA) become **your** problem, not the DB's.
- The DB transaction loses its role as the atomic boundary. You're back to two systems (file + DB) needing manual sync.
- Kafka producer's internal buffer (kafkajs / librdkafka) already does buffered-and-retried publish — adding a second disk-backed buffer in your code is duplicate plumbing.

Use case where it's genuinely the right answer: writing to a read-only Postgres replica that can't host the outbox table. Rare enough to be out of scope.

### "Exactly-once delivery without consumer de-dup"

Kafka's "exactly-once semantics" (EOS) — the transactional producer + `read_committed` consumer combination — provides **exactly-once stream processing within a Kafka topology**. For end-to-end delivery to a non-Kafka sink (your application logic, a database update, an external API call), the consumer still has to deduplicate on event id.

eventferry implements the publish-side half (transactional producer, see [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos)); the consumer side is your responsibility.

---

## Comparison vs adjacent patterns

| Pattern | Atomicity vs DB | Risk of ghost events | Operator burden | When right |
|---|---|---|---|---|
| **Transactional outbox** (eventferry) | Atomic — same DB tx | None | Run the relay process | DB write + Kafka publish must stay consistent |
| Publish-then-commit (sync) | Best-effort | High (publish acked, DB rolled back) | None at app layer; consumer must compensate | Almost never — use only with XA-capable participants |
| Queue-first, DB-second | None | High (publish acked, DB never written) | Sagas for compensation | Event sourcing where Kafka is source of truth |
| Debezium / CDC at the DB layer | DB's own WAL | None | Run Kafka Connect cluster + CDC connectors | Polyglot writers, you don't control source code |
| Disk WAL → publish | Custom | Depends on the impl | HA + replication on you | Source DB can't host outbox table |
| Hand-rolled outbox | Same as transactional outbox if done right | Same | All of it | Your stack has unusual constraints; you accept the maintenance burden |

---

## Configuration that shapes the contract

Most defaults are the strong-guarantee position. Listed here so the choices are visible in one place:

| Knob | Default | Effect on contract |
|---|---|---|
| `acks` (Kafka) | `-1` | All-replicas durability. `acks: 1` weakens to leader-only; `acks: 0` breaks the contract. |
| `idempotent` (Kafka) | `true` | Broker-side dedup on `(PID, partition, seq)`. Disable only to support a broker that rejects it. |
| `maxAttempts` (relay retry) | `5` | After 5 failed publishes, the row moves to DLQ. Increase for long maintenance windows. |
| `transactional` (Kafka) | `false` | Opt-in EOS. Required for cross-record atomicity on the consumer side. |
| `autoRecoverFromFence` | `false` | Opt-in transparent reconnect on fence. Safe on **single** instance; off on multi-instance. |
| `claimBatchSize` (relay) | `100` | Batch unit for both claim and publish. With `transactional: true`, this is also the Kafka transaction unit. |
| `reaperThresholdMs` (relay) | `30_000` | How long a claimed row can sit before the reaper releases it. Lower → faster recovery, higher → less risk of double-claim during slow publish. |

See [Operations Guide](https://sametgoktepe.github.io/eventferry/operations-guide) for the production tuning runbook.

---

## End-to-end story (in one diagram)

```
Application
   │
   │ BEGIN
   │   INSERT business row
   │   INSERT outbox row   ──── [1] atomic via DB tx
   │ COMMIT
   ▼
Database (source of truth)
   │
   │ outbox table — pending row
   ▼
Relay (your process)
   │
   │ claim batch         ──── [2] SKIP LOCKED / READPAST
   │ publish to Kafka    ──── [3] retry + classify + DLQ
   │   ↳ on fence        ──── see [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos)
   │   ↳ on backpressure ──── requeue, no attempt burned
   │   ↳ on fatal/poison ──── DLQ immediately
   │ mark done           ──── only after broker ack
   ▼
Kafka broker
   │
   │ acks=all + idempotent dedup  ──── [4] no wire-level duplicates
   ▼
Consumer
   │
   │ de-dup on event id OR read_committed
   ▼
Downstream effect
```

Break point analysis: at every arrow the next step can fail, and at every step the worst case is *retry*, never *lost* or *duplicate-applied*. That's the at-least-once contract.

---

## What's next

- **How retries, backoff, and DLQ are classified** → [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling)
- **Cross-record atomicity, fenced restart, multi-instance EOS** → [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos)
- **Consumer-side de-dup, trace context, `read_committed`** → [Consuming Events](https://sametgoktepe.github.io/eventferry/consuming-events)
- **DLQ replay and inspection** → [Dead-Letter Queue](https://sametgoktepe.github.io/eventferry/dead-letter-queue)
- **Production rollout checklist** → [Operations Guide](https://sametgoktepe.github.io/eventferry/operations-guide)
