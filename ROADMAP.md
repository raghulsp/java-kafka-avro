# Kafka Avro Test Framework — ROADMAP.md

## Phase 1 — Scaffolding (this pass) ✅
**Goal:** Compilable skeleton; zero assertions run; no containers started.

Deliverables:
- `pom.xml` with all pinned dependencies
- All framework classes with real signatures and `// TODO` bodies
- 11 TestNG test-class skeletons with `@Description` and `// TODO` arrange/act/assert comments
- Avro `.avsc` schemas + avro-maven-plugin code generation
- YAML config, testng.xml, logback, allure properties
- `SparkJobSubmitter` interface + `ShellSparkJobSubmitter` STUB (integration seam)
- `CLAUDE.md`, `SPEC.md`, `ROADMAP.md`, `.gitlab-ci.yml`

Build gate: `mvn -q clean test-compile` must succeed.

---

## Phase 2 — Must-have tests
**Goal:** Green CI on the core pipeline; containers actually started.

Tasks:
1. Wire `KafkaEnvironment.start()` in `BaseKafkaTest.@BeforeSuite`.
2. Implement `TopicManager.createTopic` teardown in `@AfterSuite`.
3. Implement bodies for (priority order):
   - `RoundTripTest` — produce + consume + assert deserialization
   - `ProductionCorrectnessTest` — key routing, headers, serde correctness
   - `SchemaConformanceTest` — register schema, send valid + invalid message
   - `TopicConfigTest` — `AdminClient.describeTopic` assertions
4. Enable CI `test` stage (remove `when: manual`).

---

## Phase 3 — Spark seam + high-value tests
**Goal:** Full pipeline covered; Spark job wired.

Tasks:
1. Implement `ShellSparkJobSubmitter`:
   - Choose Git Bash or WSL path (platform-dependent).
   - Wire `.sh` script path from config or env var.
   - Implement `awaitReady` using HTTP/Spark UI health check or log scraping.
2. Implement `TransformationLogicTest` (requires running Spark job):
   - Positive: `amount > threshold` → exactly 1 `NotificationEvent` consumed.
   - Negative: `amount <= threshold` → `assertNoMessages` via `PollingAwaiter.awaitAbsence`.
3. Implement `SchemaEvolutionTest`:
   - `assertBackwardCompatible` with `transaction-event-v2-compatible.avsc`.
   - `registerExpectingRejection` with `transaction-event-v2-incompatible.avsc`.
4. Implement `OrderingTest` — single partition, verify offsets are monotonically increasing.
5. Implement `IdempotencyTest` — produce duplicate event, assert single output.
6. Implement `PoisonMessageTest` — send raw bytes as Avro value, assert DLT receives it,
   assert main consumer is not blocked.

---

## Phase 4 — Throughput and resilience
**Goal:** Operational SLAs validated in CI.

Tasks:
1. `ConsumerLagThroughputTest` — produce burst (configurable N), measure time to drain,
   assert lag reaches zero via `AdminClient.listConsumerGroupOffsets` comparison.
2. `OffsetRecoveryTest` — commit offset, stop consumer, restart consumer pointing at Spark
   checkpoint dir, assert no message re-processing and no gap.
3. Tune Awaitility timeouts in config for CI vs. local environments.
4. Add Allure severity / epic / story annotations to test methods.
5. Publish Allure report artifact in CI and link in GitLab merge request pipeline summary.
