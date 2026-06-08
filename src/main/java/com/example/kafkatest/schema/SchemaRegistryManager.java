package com.example.kafkatest.schema;

import com.example.kafkatest.config.KafkaTestConfig;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;

import java.io.IOException;

public class SchemaRegistryManager { // class

    private static final Logger log = LoggerFactory.getLogger(SchemaRegistryManager.class);
    private static final int CACHE_CAPACITY = 100;

    private final SchemaRegistryClient client;

    public SchemaRegistryManager(KafkaTestConfig config) {
        this.client = new CachedSchemaRegistryClient(config.getSchemaRegistryUrl(), CACHE_CAPACITY);
    }

    /** Registers an Avro schema under the given subject and returns its Schema Registry ID. */
    public int registerSchema(String subject, Schema schema) {
        try {
            int id = client.register(subject, new AvroSchema(schema));
            log.info("Registered schema subject={} id={}", subject, id);
            return id;
        } catch (IOException | RestClientException e) {
            throw new RuntimeException("Failed to register schema for subject: " + subject, e);
        }
    }

    public SchemaMetadata getLatestSchema(String subject) {
        try {
            return client.getLatestSchemaMetadata(subject);
        } catch (IOException | RestClientException e) {
            throw new RuntimeException("Failed to fetch latest schema for subject: " + subject, e);
        }
    }

    public void setCompatibility(String subject, String compatibilityLevel) {
        try {
            client.updateCompatibility(subject, compatibilityLevel);
            log.info("Set compatibility subject={} level={}", subject, compatibilityLevel);
        } catch (IOException | RestClientException e) {
            throw new RuntimeException("Failed to set compatibility for subject: " + subject, e);
        }
    }

    public boolean isCompatible(String subject, Schema schema) {
        try {
            return client.testCompatibility(subject, new AvroSchema(schema));
        } catch (IOException | RestClientException e) {
            throw new RuntimeException("Compatibility test failed for subject: " + subject, e);
        }
    }

    public void assertBackwardCompatible(String subject, Schema newSchema) {
        setCompatibility(subject, "BACKWARD");
        Assert.assertTrue(isCompatible(subject, newSchema),
                "Schema is not BACKWARD compatible for subject=" + subject);
    }

    public void assertForwardCompatible(String subject, Schema newSchema) {
        setCompatibility(subject, "FORWARD");
        Assert.assertTrue(isCompatible(subject, newSchema),
                "Schema is not FORWARD compatible for subject=" + subject);
    }

    public void assertFullCompatible(String subject, Schema newSchema) {
        setCompatibility(subject, "FULL");
        Assert.assertTrue(isCompatible(subject, newSchema),
                "Schema is not FULL compatible for subject=" + subject);
    }

    /** Asserts that the given schema is incompatible with the currently registered one. */
    public void registerExpectingRejection(String subject, Schema incompatibleSchema) {
        boolean compatible = isCompatible(subject, incompatibleSchema);
        Assert.assertFalse(compatible,
                "Expected incompatible schema to be rejected for subject=" + subject
                + " but registry reported it as compatible");
    }
}
