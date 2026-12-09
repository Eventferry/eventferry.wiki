<!-- moved-to-docs -->
> 📖 **This page has moved to the eventferry docs site:** [sametgoktepe.github.io/eventferry/](https://sametgoktepe.github.io/eventferry/)

Welcome to the **eventferry** wiki — a transactional outbox toolkit for **Postgres / MySQL** with a hardened **Kafka / Redpanda** publisher.

eventferry guarantees that every domain event written inside your business transaction reaches the broker exactly once, in the order your aggregate produced it, even when the broker is down, the relay process crashes, or a deploy rolls every replica at once. No dual-writes, no message loss, no out-of-order delivery on a per-aggregate basis.

---

## At a glance

| Surface | What it gives you |
|---|---|
| **Stores** | `PostgresStore` (16+), `MysqlStore` (8+) — atomic enqueue inside your existing transaction, `SKIP LOCKED` batch claim, server-side TZ-safe reaper |
| **Relays** | Polling `Relay`, low-latency `PostgresStreamingRelay` (logical replication), `PostgresNotifyWaker` (LISTEN/NOTIFY), MySQL binlog relay |
| **Publisher** | `KafkaPublisher` with `kafkajs` + `@confluentinc/kafka-javascript` drivers, idempotent + transactional EOS, DLQ enrichment, fenced-restart, health checks |
| **Schemas** | Confluent Schema Registry serializer — Avro / Protobuf / JSON Schema, subject naming strategies, key serialization, basic / bearer auth |
| **Type safety** | `defineOutbox(registry)` — same Standard Schema registry on both sides; producer validates on enqueue, consumer validates on decode |
| **Tracing** | W3C trace context propagation end-to-end via `tracer.inject` + `extractTraceContext` — your OTel consumer span becomes a child of the producer span |

---

## Why a wiki?

The README focuses on **quick start** + **what's possible**. This wiki is the long-form home for:

- Architecture deep-dives (how the relay claims rows, how strict ordering survives concurrent claimers)
- Production playbooks (scaling many relays, retention, monitoring)
- Surface-by-surface configuration (every knob, every default, why)
- Troubleshooting recipes from real incidents
- API reference for every public export

---

## Table of contents

### Get going
- [Getting Started](https://sametgoktepe.github.io/eventferry/getting-started) — install + 30-second demo
- [Core Concepts](https://sametgoktepe.github.io/eventferry/transactional-outbox-nodejs) — outbox pattern, relay, store, publisher
- [Packages](https://sametgoktepe.github.io/eventferry/packages) — what each `@eventferry/*` package does and when to pull it in

### Adapters
- [Postgres Adapter](https://sametgoktepe.github.io/eventferry/postgres-to-kafka)
- [MySQL Adapter](https://sametgoktepe.github.io/eventferry/mysql-binlog-to-kafka)
- [Kafka Publisher](https://sametgoktepe.github.io/eventferry/kafka-publisher)

### Type & schema
- [Type-Safe Events](https://sametgoktepe.github.io/eventferry/type-safe-events) — `defineOutbox(registry)`
- [Schema Registry](https://sametgoktepe.github.io/eventferry/schema-registry) — Avro / Protobuf / JSON Schema

### Security & connection
- [Authentication and TLS](https://sametgoktepe.github.io/eventferry/authentication-and-tls) — mTLS, SASL/PLAIN, SCRAM, OAUTHBEARER, dev-cluster recipes
- [AWS MSK IAM](https://sametgoktepe.github.io/eventferry/aws-msk-iam) — `@eventferry/kafka-iam` helper

### Operational features
- [Delivery Guarantees](https://sametgoktepe.github.io/eventferry/delivery-guarantees) — what eventferry promises end-to-end, and the patterns it deliberately doesn't implement
- [Transactions and EOS](https://sametgoktepe.github.io/eventferry/transactions-and-eos) — idempotent vs transactional, fenced-restart, multi-instance strategy
- [Admin Operations](https://sametgoktepe.github.io/eventferry/admin-operations) — `publisher.admin()`, `ensureTopics`, `validateTopicsOnConnect`
- [Observability](https://sametgoktepe.github.io/eventferry/observability) — OTel tracing, hooks, librdkafka stats, health checks
- [Consuming Events](https://sametgoktepe.github.io/eventferry/consuming-events) — `decode`, `extractTraceContext`, typed payload via registry
- [Dead-Letter Queue](https://sametgoktepe.github.io/eventferry/dead-letter-queue) — enriched headers, routing recipe
- [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling) — `errorKind` taxonomy, backpressure, quota

### Operations
- [Operations Guide](https://sametgoktepe.github.io/eventferry/operations-guide) — production checklist, scaling, retention, monitoring
- [Migrations and Upgrades](https://sametgoktepe.github.io/eventferry/migrations-and-upgrades)
- [Troubleshooting](https://sametgoktepe.github.io/eventferry/troubleshooting)

### Reference
- [API Reference](https://sametgoktepe.github.io/eventferry/api-reference)
- [FAQ](https://sametgoktepe.github.io/eventferry/faq)
- [Roadmap](https://sametgoktepe.github.io/eventferry/roadmap)

---

## Versions

| Package | Latest |
|---|---|
| `@eventferry/core` | 3.4.0 |
| `@eventferry/postgres` | 3.3.2 |
| `@eventferry/mysql` | 3.3.2 |
| `@eventferry/kafka` | 3.5.0 |
| `@eventferry/schema-registry` | 3.4.0 |
| `@eventferry/kafka-iam` | 0.2.1 |
| `@eventferry/all` (meta) | 3.2.5 |

Each package follows independent SemVer. The `all` meta-package re-exports the core + DB + Kafka + Schema Registry surfaces — install it if you don't want to manage individual packages.

---

## Project links

- **Repository** — https://github.com/SametGoktepe/eventferry
- **Issues** — https://github.com/SametGoktepe/eventferry/issues
- **Changelogs** — each package ships its own `CHANGELOG.md` in the npm tarball
- **License** — MIT
