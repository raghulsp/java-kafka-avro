# Build: Kafka Messaging Test Framework — Scaffolding

## Role & objective
You are setting up a **test automation framework** (scaffolding only — do NOT run tests, do NOT stand up live infrastructure) for validating a Kafka-based real-time notification pipeline. The pipeline under test is: an **input Kafka topic → a Spark Structured Streaming job (submitted via an existing `.sh` script) → an output Kafka topic**. Messages are **Avro, governed by a Confluent Schema Registry**.

Your job is to produce a clean, layered Java framework with all building blocks in place and test-class **skeletons** (compilable, with `// TODO` bodies — no assertions executed, no containers actually started in this pass). The Spark `.sh` submission is an **integration seam**: define the interface and a stub implementation, marked clearly for later wiring.

## Tech stack (pin consistent versions; resolve compatible ones)
- Java 17, Maven
- TestNG (NOT JUnit)
- Testcontainers — Kafka module + a `GenericContainer` for Confluent Schema Registry, networked to the Kafka container on a shared Docker network
- Confluent Avro serializers/deserializers + Schema Registry client (pin Confluent Platform images to one consistent 7.x line)
- Apache Avro (`.avsc` schemas, generated POJOs via avro-maven-plugin)
- Awaitility for poll-with-timeout
- Allure for reporting
- SLF4J + Logback

## Package structure
```
com.example.kafkatest
├── config        # KafkaTestConfig — loads bootstrap, registry URL, topics, timeouts from YAML
├── environment   # KafkaEnvironment — Testcontainers lifecycle (Kafka + Schema Registry, shared network)
├── admin         # TopicManager — AdminClient wrapper: create/delete topics w/ partitions & RF
├── schema        # SchemaRegistryManager — register subjects, fetch, check compatibility modes
├── producer      # AvroEventProducer — serialization, key assignment, headers
├── consumer      # AvroEventConsumer — subscribe, deserialize, collect
├── await         # PollingAwaiter — Awaitility wrapper; NEVER Thread.sleep
├── data          # fluent test-data builders (e.g., TransactionEventBuilder)
├── assertion     # KafkaAssertions — payload, key, partition, headers, count, AND message-absence
├── spark         # SparkJobSubmitter (interface) + ShellSparkJobSubmitter (STUB seam)
└── tests         # TestNG test-class skeletons, one per coverage area
src/main/avro     # .avsc schema files (transaction event, notification event)
src/test/resources# kafka-test-config.yaml, testng.xml, allure props, sample .avsc
```

## Component responsibilities
- **KafkaTestConfig**: externalize everything (bootstrap servers, registry URL, input/output/DLT topic names, partition counts, timeouts). No hardcoded values in tests.
- **KafkaEnvironment**: own start/stop of Kafka + Schema Registry containers on a shared network so the registry reaches the broker. Expose resolved bootstrap + registry URLs. (Scaffold the lifecycle methods; do not actually start in this pass — leave wiring behind a `@BeforeSuite` stub.)
- **TopicManager**: create topics with explicit partition count + replication factor (never rely on auto-create); delete on teardown.
- **SchemaRegistryManager**: register/fetch subjects; expose helpers to set and assert BACKWARD / FORWARD / FULL compatibility, and to assert an incompatible schema is rejected.
- **AvroEventProducer / AvroEventConsumer**: wire Confluent Avro serde to the registry; producer handles key + headers; consumer deserializes back to typed records and accumulates them.
- **PollingAwaiter**: the core async utility — wait up to a bound for a condition. Every async assertion goes through this. No fixed sleeps anywhere.
- **KafkaAssertions**: assert payload fields, message key, target partition, headers, record count, and — critically — the **absence** of any message (for negative cases).
- **SparkJobSubmitter (seam)**: `interface SparkJobSubmitter` with `submit(...)` / `awaitReady(...)` / `stop(...)`. `ShellSparkJobSubmitter` is a STUB that documents how it will invoke the real `.sh` (on Windows, via Git Bash / WSL bash — a shell script can't run under cmd/PowerShell). Throw `UnsupportedOperationException("integration seam — wire real .sh here")` in the body and mark with `// TODO: integration seam`. Do not attempt real submission.

## Test skeletons to scaffold (TestNG classes, `// TODO` bodies only)
1. `RoundTripTest` — produce → consume back → deserializes
2. `ProductionCorrectnessTest` — right topic, right partition for key, headers, serialization
3. `SchemaConformanceTest` — message validates against registered schema
4. `SchemaEvolutionTest` — backward + forward compatible read; incompatible schema rejected
5. `TransformationLogicTest` — positive (above-threshold → one output msg) AND negative (below-threshold → NO output msg)
6. `OrderingTest` — same-key messages ordered within a partition
7. `IdempotencyTest` — replayed/duplicate event not double-processed
8. `PoisonMessageTest` — malformed event routes to DLT; consumer keeps progressing
9. `OffsetRecoveryTest` — resume from committed offset/checkpoint after restart (notes the Spark checkpoint angle)
10. `ConsumerLagThroughputTest` — burst of N events; all consumed in bound; lag drains to zero
11. `TopicConfigTest` — partition count, RF, retention match expected

Each test method: clear name, Allure `@Description`, and a `// TODO` body describing the arrange/act/assert it will perform. Do not implement assertions yet.

## Coding conventions (MANDATORY)
- On **every** class and interface declaration, add a trailing comment `// class` or `// interface` respectively — e.g. `public class TopicManager { // class` and `public interface SparkJobSubmitter { // interface`.
- TestNG only. Java 17 idioms.
- Never use `Thread.sleep` — all waiting goes through `PollingAwaiter`.
- All config externalized to YAML; no magic strings in tests.
- Mark every integration point with `// TODO: integration seam`.

## Also generate (handoff docs)
- `CLAUDE.md` — project overview, stack, how the layers fit, conventions above.
- `SPEC.md` — the architecture + coverage matrix (the 11 areas, marked must-have / high-value / maturity).
- `ROADMAP.md` — phased plan: Phase 1 scaffolding (this pass) → Phase 2 implement must-have tests → Phase 3 wire real `.sh` + high-value tests → Phase 4 throughput/resilience.
- `pom.xml` with the dependencies above.
- A skeleton `.gitlab-ci.yml` (stages: build, test — test stage stubbed/allowed-to-skip for now).

## Out of scope for this pass
- Do NOT execute tests or start containers.
- Do NOT implement the real Spark `.sh` submission — stub only.
- Do NOT generate the Spark application itself.
- Build must compile; test bodies remain `// TODO`.

Start by laying out the package skeleton and the three handoff docs, then fill in each component's method signatures and the test skeletons.