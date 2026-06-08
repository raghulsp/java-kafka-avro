package com.example.kafkatest.tests;

import com.example.kafkatest.admin.TopicManager;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import com.example.kafkatest.schema.SchemaRegistryManager;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class SchemaConformanceTest extends BaseKafkaTest { // class

    @Test
    @Description("Register the TransactionEvent Avro schema under the input-topic subject and " +
                 "verify a valid message is accepted without serialization error.")
    public void validMessageConformsToRegisteredSchema() {
        // TODO: Arrange — SchemaRegistryManager.registerSchema(subject, TransactionEvent.SCHEMA$)
        // TODO: Act    — produce a valid TransactionEvent via AvroEventProducer
        // TODO: Assert  — no SerializationException thrown; record consumed successfully
    }

    @Test
    @Description("Attempt to send a raw byte payload that does not match the registered Avro schema; " +
                 "verify the consumer raises a deserialization error.")
    public void malformedPayloadFailsSchemaValidation() {
        // TODO: Arrange — register TransactionEvent schema; build raw invalid bytes
        // TODO: Act    — produce invalid bytes using a plain KafkaProducer (bypass Avro serializer)
        // TODO: Assert  — AvroEventConsumer.poll() throws or records end up on DLT;
        // TODO:          KafkaAssertions.assertNoMessages(outputConsumer.getCollected())
    }

    @Test
    @Description("Verify that the Schema Registry stores exactly the expected schema fingerprint " +
                 "after registration (guards against registry drift).")
    public void registeredSchemaFingerprintMatchesLocal() {
        // TODO: Arrange — SchemaRegistryManager.registerSchema(subject, TransactionEvent.SCHEMA$)
        // TODO: Act    — SchemaRegistryManager.getLatestSchema(subject)
        // TODO: Assert  — compare retrieved schema fingerprint / hash with TransactionEvent.SCHEMA$.hashCode()
    }
}
