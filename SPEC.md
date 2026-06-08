# Kafka Avro Test Framework — SPEC.md

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│  Test Suite (TestNG, Allure)                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────────────────┐  │
│  │ BaseKafkaTest│  │ Test classes │  │ KafkaAssertions           │  │
│  │ @BeforeSuite │  │ (11 skeletons│  │ assertPayload, assertKey  │  │
│  │ @AfterSuite  │  │  + TODOs)    │  │ assertNoMessages, …       │  │
│  └──────┬───────┘  └──────┬───────┘  └──────────────────────────-┘  │
│         │                 │                                           │
│  ┌──────▼─────────────────▼──────────────────────────────────────┐  │
│  │ Framework support (src/main/java)                              │  │
│  │  KafkaTestConfig  ─── loads kafka-test-config.yaml            │  │
│  │  KafkaEnvironment ─── Testcontainers (Kafka + SchemaRegistry) │  │
│  │  TopicManager     ─── AdminClient wrapper                     │  │
│  │  SchemaRegistryManager ── Confluent registry client           │  │
│  │  AvroEventProducer / AvroEventConsumer                        │  │
│  │  PollingAwaiter   ─── Awaitility (no Thread.sleep)            │  │
│  │  TransactionEventBuilder / NotificationEventBuilder           │  │
│  │  SparkJobSubmitter (interface) / ShellSparkJobSubmitter (STUB) │  │
│  └───────────────────────────────────────────────────────────────┘  │
│                                                                       │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ External infrastructure (Docker via Testcontainers)            │  │
│  │  confluentinc/cp-kafka:7.6.1          (input + output topics)  │  │
│  │  confluentinc/cp-schema-registry:7.6.1                        │  │
│  │  [Spark job submitted via .sh — integration seam, Phase 3]    │  │
│  └────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

## Coverage matrix

| # | Test class | What it validates | Priority | Phase |
|---|---|---|---|---|
| 1 | `RoundTripTest` | Produce a `TransactionEvent` → deserialize it back correctly | **Must-have** | P2 |
| 2 | `ProductionCorrectnessTest` | Right topic, right partition for key, headers present, Avro serde correct | **Must-have** | P2 |
| 3 | `SchemaConformanceTest` | Message validates against the registered schema; incompatible message rejected | **Must-have** | P2 |
| 4 | `SchemaEvolutionTest` | BACKWARD-compatible field add accepted; mandatory-field-add incompatible schema rejected | High-value | P3 |
| 5 | `TransformationLogicTest` | amount > threshold → 1 `NotificationEvent` emitted (**positive**); amount ≤ threshold → **no output** (**negative**) | **Must-have** | P3 (needs Spark seam) |
| 6 | `OrderingTest` | Same-key messages arrive ordered within partition | High-value | P3 |
| 7 | `IdempotencyTest` | Replayed/duplicate `TransactionEvent` is not double-processed | High-value | P3 |
| 8 | `PoisonMessageTest` | Malformed event routes to DLT topic; downstream consumer keeps progressing | High-value | P3 |
| 9 | `OffsetRecoveryTest` | After simulated restart, consumer resumes from committed offset / Spark checkpoint | Maturity | P4 |
| 10 | `ConsumerLagThroughputTest` | Burst of N events all consumed within bound; lag drains to zero | Maturity | P4 |
| 11 | `TopicConfigTest` | Partition count, RF, and retention of input/output/DLT topics match config | **Must-have** | P2 |

### Priority definitions
- **Must-have (P1/P2):** Core pipeline correctness. Not skippable.
- **High-value (P3):** Catches subtle production bugs (DLT routing, ordering, idempotency).
  Implement before promoting to production.
- **Maturity (P4):** Operational SLAs and resilience. Implement as the pipeline matures.

## Transformation threshold
The Spark job emits a `NotificationEvent` only when `TransactionEvent.amount > threshold`.
The threshold is externalised in `kafka-test-config.yaml` (`notification_threshold`).
`TransformationLogicTest` uses `TransactionEventBuilder.aboveThreshold(threshold)` and
`TransactionEventBuilder.belowThreshold(threshold)` to drive both branches.

## Schema subjects (Confluent format)
| Topic | Value subject |
|---|---|
| input (transactions-input) | `transactions-input-value` |
| output (notifications-output) | `notifications-output-value` |
| DLT (transactions-dlt) | `transactions-dlt-value` |
