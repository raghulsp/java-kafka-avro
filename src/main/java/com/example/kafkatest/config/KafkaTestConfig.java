package com.example.kafkatest.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

public class KafkaTestConfig { // class

    private static final Logger log = LoggerFactory.getLogger(KafkaTestConfig.class);
    private static final String DEFAULT_RESOURCE = "kafka-test-config.yaml";

    private String bootstrapServers;
    private String schemaRegistryUrl;
    private String inputTopic;
    private String outputTopic;
    private String dltTopic;
    private int partitionCount;
    private short replicationFactor;
    private long consumerTimeoutMs;
    private long producerTimeoutMs;
    private long awaitTimeoutMs;
    private long awaitPollIntervalMs;
    private double notificationThreshold;

    private KafkaTestConfig() {}

    public static KafkaTestConfig load() {
        return load(DEFAULT_RESOURCE);
    }

    @SuppressWarnings("unchecked")
    public static KafkaTestConfig load(String classpathResource) {
        Yaml yaml = new Yaml();
        try (InputStream in = KafkaTestConfig.class.getClassLoader()
                .getResourceAsStream(classpathResource)) {
            if (in == null) {
                throw new IllegalStateException("Config file not found on classpath: " + classpathResource);
            }
            Map<String, Object> root = yaml.load(in);
            KafkaTestConfig cfg = new KafkaTestConfig();

            cfg.bootstrapServers  = (String) root.get("bootstrap_servers");
            cfg.schemaRegistryUrl = (String) root.get("schema_registry_url");

            Map<String, Object> topics = (Map<String, Object>) root.get("topics");
            cfg.inputTopic  = (String) topics.get("input");
            cfg.outputTopic = (String) topics.get("output");
            cfg.dltTopic    = (String) topics.get("dlt");

            Map<String, Object> topicDefs = (Map<String, Object>) root.get("topic_defaults");
            cfg.partitionCount     = (Integer) topicDefs.get("partition_count");
            cfg.replicationFactor  = ((Number) topicDefs.get("replication_factor")).shortValue();

            Map<String, Object> timeouts = (Map<String, Object>) root.get("timeouts");
            cfg.consumerTimeoutMs    = ((Number) timeouts.get("consumer_ms")).longValue();
            cfg.producerTimeoutMs    = ((Number) timeouts.get("producer_ms")).longValue();
            cfg.awaitTimeoutMs       = ((Number) timeouts.get("await_ms")).longValue();
            cfg.awaitPollIntervalMs  = ((Number) timeouts.get("await_poll_interval_ms")).longValue();

            cfg.notificationThreshold = ((Number) root.get("notification_threshold")).doubleValue();

            log.debug("Loaded KafkaTestConfig bootstrap={} registry={}", cfg.bootstrapServers, cfg.schemaRegistryUrl);
            return cfg;
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config: " + classpathResource, e);
        }
    }

    // Runtime setters — used by KafkaEnvironment.overlayConfig() to inject container URLs
    public void setBootstrapServers(String bootstrapServers)   { this.bootstrapServers = bootstrapServers; }
    public void setSchemaRegistryUrl(String schemaRegistryUrl) { this.schemaRegistryUrl = schemaRegistryUrl; }

    public String getBootstrapServers()     { return bootstrapServers; }
    public String getSchemaRegistryUrl()    { return schemaRegistryUrl; }
    public String getInputTopic()           { return inputTopic; }
    public String getOutputTopic()          { return outputTopic; }
    public String getDltTopic()             { return dltTopic; }
    public int    getPartitionCount()       { return partitionCount; }
    public short  getReplicationFactor()    { return replicationFactor; }
    public long   getConsumerTimeoutMs()    { return consumerTimeoutMs; }
    public long   getProducerTimeoutMs()    { return producerTimeoutMs; }
    public long   getAwaitTimeoutMs()       { return awaitTimeoutMs; }
    public long   getAwaitPollIntervalMs()  { return awaitPollIntervalMs; }
    public double getNotificationThreshold(){ return notificationThreshold; }
}
