<!-- moved-to-docs -->
> 📖 **This page has moved to the eventferry docs site:** [sametgoktepe.github.io/eventferry/api-reference](https://sametgoktepe.github.io/eventferry/api-reference)

Public exports per package. This is a typed-reference index — for narrative explanations, follow the links into the deeper pages.

For the canonical, always-up-to-date source: each package's `dist/index.d.ts` (shipped in the npm tarball).

---

## `@eventferry/core`

```ts
import {
  // Orchestration
  Relay,
  type RelayOptions,
  type RelayHooks,
  type RetryConfig,
  type DlqConfig,

  // Type-safe events
  defineOutbox,
  type OutboxRegistry,
  type TopicDefinition,
  type EnqueueInput,
  type OutboxConsumer,
  type OutboxProducer,
  OutboxValidationError,

  // Types
  type OutboxRecord,
  type OutboxMessageInput,
  type OutboxStore,
  type Publisher,
  type PublishableMessage,
  type PublishResult,
  type PublishErrorKind,
  type Serializer,
  type Logger,
  type Tracing,

  // Standard Schema interop
  type StandardSchemaV1,
} from "@eventferry/core";
```

| Surface | Page |
|---|---|
| `Relay` + retry / DLQ config | [Core Concepts](https://sametgoktepe.github.io/eventferry/transactional-outbox-nodejs), [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling), [Dead-Letter Queue](https://sametgoktepe.github.io/eventferry/dead-letter-queue) |
| `defineOutbox`, `OutboxValidationError` | [Type-Safe Events](https://sametgoktepe.github.io/eventferry/type-safe-events) |
| `PublishErrorKind` taxonomy | [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling) |

---

## `@eventferry/postgres`

```ts
import {
  PostgresStore,
  type PostgresStoreOptions,
  createMigrationSql,

  PostgresStreamingRelay,
  type PostgresStreamingRelayOptions,

  PostgresNotifyWaker,
  type PostgresNotifyWakerOptions,
} from "@eventferry/postgres";
```

Page: [Postgres Adapter](https://sametgoktepe.github.io/eventferry/postgres-to-kafka)

---

## `@eventferry/mysql`

```ts
import {
  MysqlStore,
  type MysqlStoreOptions,
  createMigrationSql,

  MysqlBinlogRelay,
  type MysqlBinlogRelayOptions,
} from "@eventferry/mysql";
```

Page: [MySQL Adapter](https://sametgoktepe.github.io/eventferry/mysql-binlog-to-kafka)

---

## `@eventferry/kafka`

```ts
import {
  // Publisher
  KafkaPublisher,
  type KafkaPublisherOptions,
  type DriverKind,                         // "kafkajs" | "confluent"

  // Connection config
  type KafkaConnectionConfig,
  type TlsConfig,
  type SaslConfig,
  type SaslPasswordConfig,
  type SaslOauthbearerConfig,
  type OauthBearerToken,

  // Producer behavior
  type ProducerBehaviorConfig,
  type KafkaJsPartitionerChoice,           // "default" | "legacy" | "java-compatible"
  type LibrdkafkaStats,

  // Hooks + tracing
  type KafkaPublisherHooks,
  type KafkaTracer,
  type SpanLike,
  type SpanAttributeValue,
  NoopKafkaTracer,

  // Admin
  type KafkaAdmin,
  type KafkaDriverAdmin,
  type TopicCreateSpec,
  type TopicMetadata,
  type PartitionMetadata,
  type PartitionGrowSpec,

  // Health
  type HealthStatus,

  // Driver layer (advanced)
  KafkaJsDriver,
  ConfluentDriver,
  type KafkaDriver,
  buildConfluentClientConfig,
  classifyKafkajsError,
  classifyConfluentError,
} from "@eventferry/kafka";
```

Subpath:

```ts
import {
  decode,
  decodeHeaders,
  extractTraceContext,
  type IncomingKafkaMessage,
  type IncomingHeaders,
  type DecodedHeaders,
  type DecodedMessage,
  type DecodeOptions,
  type Decoder,
  type TraceContext,
} from "@eventferry/kafka/consume";
```

| Surface | Page |
|---|---|
| `KafkaPublisher` configuration | [Kafka Publisher](https://sametgoktepe.github.io/eventferry/kafka-publisher) |
| `TlsConfig`, `SaslConfig` | [Authentication and TLS](https://sametgoktepe.github.io/eventferry/authentication-and-tls) |
| `ProducerBehaviorConfig` knobs | [Kafka Publisher](https://sametgoktepe.github.io/eventferry/kafka-publisher) |
| `KafkaPublisherHooks`, `KafkaTracer` | [Observability](https://sametgoktepe.github.io/eventferry/observability) |
| `KafkaAdmin`, `TopicCreateSpec`, etc. | [Admin Operations](https://sametgoktepe.github.io/eventferry/admin-operations) |
| `HealthStatus` | [Observability](https://sametgoktepe.github.io/eventferry/observability) |
| `decode`, `extractTraceContext` | [Consuming Events](https://sametgoktepe.github.io/eventferry/consuming-events) |
| `classifyKafkajsError`, `classifyConfluentError` | [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling) |

---

## `@eventferry/schema-registry`

```ts
import {
  SchemaRegistrySerializer,
  type SchemaRegistrySerializerOptions,
  type SchemaSpec,
  type SchemaType,                         // "AVRO" | "PROTOBUF" | "JSON"
  type SubjectNameStrategy,                // "TopicNameStrategy" | "RecordNameStrategy" | "TopicRecordNameStrategy"
  type SchemaRegistryAuth,
  type SchemaRegistryClient,
} from "@eventferry/schema-registry";
```

Page: [Schema Registry](https://sametgoktepe.github.io/eventferry/schema-registry)

---

## `@eventferry/kafka-iam`

```ts
import {
  createMskIamSasl,
  type MskIamSaslOptions,
  type MskIamSigner,
} from "@eventferry/kafka-iam";
```

Page: [AWS MSK IAM](https://sametgoktepe.github.io/eventferry/aws-msk-iam)

---

## `@eventferry/all`

Re-exports everything from `core` + `postgres` + `mysql` + `kafka` + `schema-registry`. Same names, no namespacing:

```ts
import {
  Relay,
  PostgresStore,
  MysqlStore,
  KafkaPublisher,
  SchemaRegistrySerializer,
  defineOutbox,
  // ...everything from the inner packages
} from "@eventferry/all";
```

`@eventferry/kafka-iam` is **not** re-exported by `@eventferry/all` (AWS-specific). Install separately if needed.

Page: [Packages](https://sametgoktepe.github.io/eventferry/packages)

---

## Method index by interface

### `OutboxStore`

```ts
interface OutboxStore<Tx = unknown> {
  enqueue(tx: Tx, msg: OutboxMessageInput): Promise<string>;
  claimBatch(size: number): Promise<OutboxRecord[]>;
  markDone(recordIds: string[]): Promise<void>;
  markFailed(recordId: string, nextRetryAt: Date | null, status: "failed" | "dead"): Promise<void>;
  requeue?(recordId: string, retryAt: Date): Promise<void>;          // optional
  purgeDone?(opts: { olderThanMs: number; batchSize: number }): Promise<number>;
  init?(): Promise<void>;
  close?(): Promise<void>;
}
```

### `Publisher`

```ts
interface Publisher {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  publish(messages: PublishableMessage[]): Promise<PublishResult[]>;
  publishToDlq?(message: PublishableMessage, error: Error): Promise<void>;
  readonly transactional?: boolean;
}
```

### `KafkaDriver`

```ts
interface KafkaDriver {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  sendBatch(messages: PublishableMessage[]): Promise<PublishResult[]>;
  readonly transactional: boolean;
  admin?(): Promise<KafkaDriverAdmin>;
}
```

### `KafkaAdmin`

```ts
interface KafkaAdmin {
  listTopics(): Promise<string[]>;
  describeTopics(topics: string[]): Promise<TopicMetadata[]>;
  createTopics(specs: TopicCreateSpec[]): Promise<void>;
  createPartitions(specs: PartitionGrowSpec[]): Promise<void>;
  close(): Promise<void>;
}
```

### `KafkaTracer`

```ts
interface KafkaTracer {
  startPublishSpan(name: string, attributes: Record<string, SpanAttributeValue>): SpanLike;
  inject?(span: SpanLike, headers: Record<string, string>): void;
}
```

### `Serializer`

```ts
interface Serializer {
  readonly contentType: string;
  serialize(record: OutboxRecord): Promise<Buffer>;
}
```

---

## `PublishErrorKind` reference

```ts
type PublishErrorKind =
  | "retriable"      // transient — retry per backoff
  | "fatal"          // skip retry, DLQ immediately
  | "poison"         // record-level rejection, DLQ immediately
  | "backpressure"   // requeue without attempts++
  | "quota"          // retry with quotaMultiplier × backoff
  | "fenced";        // producer epoch fenced
```

Full mapping table → [Reliability and Error Handling](https://sametgoktepe.github.io/eventferry/reliability-and-error-handling).

---

## `HealthStatus`

```ts
interface HealthStatus {
  ok: boolean;
  latencyMs: number;
  timestamp: number;
  error?: Error;
}
```

`publisher.healthCheck({ timeoutMs })` returns this. See [Observability](https://sametgoktepe.github.io/eventferry/observability).
