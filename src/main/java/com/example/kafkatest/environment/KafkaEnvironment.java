package com.example.kafkatest.environment;

import com.example.kafkatest.config.KafkaTestConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

public class KafkaEnvironment { // class

    private static final Logger log = LoggerFactory.getLogger(KafkaEnvironment.class);

    private static final String CONFLUENT_VERSION = "7.6.1";
    private static final DockerImageName KAFKA_IMAGE =
            DockerImageName.parse("confluentinc/cp-kafka:" + CONFLUENT_VERSION);
    private static final DockerImageName REGISTRY_IMAGE =
            DockerImageName.parse("confluentinc/cp-schema-registry:" + CONFLUENT_VERSION);

    private static final String KAFKA_ALIAS   = "kafka";
    private static final int    REGISTRY_PORT = 8081;

    private Network              network;
    private KafkaContainer       kafkaContainer;
    private GenericContainer<?>  schemaRegistryContainer;
    private volatile boolean     started;

    public KafkaEnvironment() {}

    public void start() {
        log.info("Starting KafkaEnvironment (Kafka + Schema Registry on shared Docker network)");

        network = Network.newNetwork();

        kafkaContainer = new KafkaContainer(KAFKA_IMAGE)
                .withNetwork(network)
                .withNetworkAliases(KAFKA_ALIAS);

        kafkaContainer.start();
        log.info("Kafka broker started — external bootstrap={}", kafkaContainer.getBootstrapServers());

        schemaRegistryContainer = new GenericContainer<>(REGISTRY_IMAGE)
                .withNetwork(network)
                .withNetworkAliases("schema-registry")
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                // Kafka is reachable inside the Docker network via the alias and its internal BROKER listener (port 9092)
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", KAFKA_ALIAS + ":9092")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + REGISTRY_PORT)
                .withExposedPorts(REGISTRY_PORT)
                .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));

        schemaRegistryContainer.start();
        started = true;
        log.info("KafkaEnvironment ready — bootstrap={} registry={}",
                 getBootstrapServers(), getSchemaRegistryUrl());
    }

    public void stop() {
        log.info("Stopping KafkaEnvironment containers");
        if (schemaRegistryContainer != null && schemaRegistryContainer.isRunning()) {
            schemaRegistryContainer.stop();
        }
        if (kafkaContainer != null && kafkaContainer.isRunning()) {
            kafkaContainer.stop();
        }
        if (network != null) {
            network.close();
        }
        started = false;
    }

    public String getBootstrapServers() {
        requireStarted();
        return kafkaContainer.getBootstrapServers();
    }

    public String getSchemaRegistryUrl() {
        requireStarted();
        return "http://" + schemaRegistryContainer.getHost()
               + ":" + schemaRegistryContainer.getMappedPort(REGISTRY_PORT);
    }

    /** Overlays the runtime-resolved container URLs onto a loaded KafkaTestConfig and returns it. */
    public KafkaTestConfig overlayConfig(KafkaTestConfig base) {
        requireStarted();
        base.setBootstrapServers(getBootstrapServers());
        base.setSchemaRegistryUrl(getSchemaRegistryUrl());
        return base;
    }

    public boolean isStarted() { return started; }

    private void requireStarted() {
        if (!started) {
            throw new IllegalStateException("KafkaEnvironment has not been started — call start() first");
        }
    }
}
