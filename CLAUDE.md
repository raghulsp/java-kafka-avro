# Kafka Avro Test Framework — CLAUDE.md

## Purpose
End-to-end test automation framework for a Kafka-based real-time notification pipeline:

```
Input Kafka topic (TransactionEvent)
  → Spark Structured Streaming job (submitted via .sh script)
    → Output Kafka topic (NotificationEvent)
```

Messages are Avro, governed by a Confluent Schema Registry.

## Tech stack (pinned)
| Layer | Library | Version |
|---|---|---|
| Language | Java | 17 bytecode (JDK 17+) |
| Build | Maven | 3.9+ |
| Test runner | TestNG | 7.10.2 |
| Containers | Testcontainers (kafka + generic) | 1.20.4 |
| Broker image | confluentinc/cp-kafka | 7.6.1 |
| Registry image | confluentinc/cp-schema-registry | 7.6.1 |
| Serde | kafka-avro-serializer | 7.6.1 |
| Schema client | kafka-schema-registry-client | 7.6.1 |
| Schema format | Apache Avro + avro-maven-plugin | 1.11.3 |
| Kafka clients | kafka-clients | 3.6.2 |
| Async | Awaitility | 4.2.2 |
| Reporting | Allure TestNG | 2.29.0 |
| Logging | SLF4J + Logback | 2.0.13 / 1.5.6 |
| Config | SnakeYAML | 2.2 |

## Package map (all under `com.example.kafkatest`)
```
config/       KafkaTestConfig       — loads kafka-test-config.yaml; all externalized config
environment/  KafkaEnvironment      — Testcontainers lifecycle; exposes resolved URLs
admin/        TopicManager          — AdminClient: create/delete/describe topics
schema/       SchemaRegistryManager — register subjects, check compatibility
producer/     AvroEventProducer<V>  — KafkaProducer wired to KafkaAvroSerializer
consumer/     AvroEventConsumer<V>  — KafkaConsumer wired to KafkaAvroDeserializer
await/        PollingAwaiter        — Awaitility wrapper; the ONLY waiting primitive
data/         TransactionEventBuilder, NotificationEventBuilder — fluent test data
assertion/    KafkaAssertions       — static asserts: payload, key, partition, headers,
                                      count, and message ABSENCE
spark/        SparkJobSubmitter (interface), ShellSparkJobSubmitter (STUB seam),
              SparkSubmitSpec (record)
avro/*        Generated POJOs: TransactionEvent, NotificationEvent (+ enums)
```

Tests live in `src/test/java/com/example/kafkatest/tests/` and extend `BaseKafkaTest`.

## Avro schemas
Source files: `src/main/avro/`
- `transaction-event.avsc` — TransactionEvent (fields: transactionId, accountId, amount,
  currency, timestamp, type:enum{DEBIT,CREDIT})
- `notification-event.avsc` — NotificationEvent (fields: notificationId, accountId,
  channel:enum{EMAIL,SMS,PUSH}, message, timestamp, sourceTransactionId)

Generated POJOs land in `target/generated-sources/avro/com/example/kafkatest/avro/`.
Run `mvn generate-sources` to regenerate after schema changes.

Sample schemas + an intentionally-incompatible variant for schema-evolution tests are in
`src/test/resources/avro/`.

## Mandatory coding conventions (ENFORCED)
1. **Trailing marker comment** — every class and interface declaration ends with:
   `public class Foo { // class`   or   `public interface Bar { // interface`
   Records also get `// class`.
2. **No `Thread.sleep`** — all waiting goes through `PollingAwaiter` (Awaitility).
3. **No hardcoded strings in tests** — all topic names, URLs, timeouts come from
   `KafkaTestConfig`.
4. **Integration seam tagging** — every stub / placeholder carries `// TODO: integration seam`.

## Building
```bash
# Compile only (avro codegen + main + test sources, no test execution, no containers)
mvn -q clean test-compile

# Full test run (Phase 2+, requires Docker)
mvn test

# Generate Allure report
mvn allure:report
```

## Phase status
- **Phase 1 (current):** Scaffolding only. Test bodies are `// TODO`. Containers NOT started.
  `ShellSparkJobSubmitter` throws `UnsupportedOperationException` (integration seam).
- **Phase 2:** Implement must-have tests (see ROADMAP.md).
- **Phase 3:** Wire real `.sh` + high-value tests.
- **Phase 4:** Throughput and resilience.

## Spark `.sh` integration note
On Windows, shell scripts cannot be run by `cmd.exe` or `PowerShell`. The stub
`ShellSparkJobSubmitter` documents the two options for Phase 3:
- **Git Bash:** `new ProcessBuilder("C:\\Program Files\\Git\\bin\\bash.exe", "-c", scriptPath)`
- **WSL:** `new ProcessBuilder("wsl", "bash", "-c", scriptPath)`
