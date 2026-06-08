package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

import java.util.Map;

public class ProductionCorrectnessTest extends BaseKafkaTest { // class

    @Test
    @Description("Verify that a produced record lands on the correct topic and that its " +
                 "message key matches the accountId used for partition affinity.")
    public void recordKeyMatchesAccountId() {
        // TODO: Arrange — TransactionEventBuilder.aTransaction().withAccountId("acct-123").build()
        // TODO: Act    — produce with key = event.getAccountId()
        // TODO:          consume from input topic
        // TODO: Assert  — KafkaAssertions.assertMessageKey(record, "acct-123")
    }

    @Test
    @Description("Verify that custom string headers survive the produce→consume round-trip intact.")
    public void headersPreservedAfterRoundTrip() {
        // TODO: Arrange — build a TransactionEvent
        // TODO: Act    — produce with Map.of("source", "test-producer", "version", "1")
        // TODO:          consume
        // TODO: Assert  — KafkaAssertions.assertHeader(record, "source", "test-producer")
        // TODO:          KafkaAssertions.assertHeader(record, "version", "1")
    }

    @Test
    @Description("Verify that two messages with the same key land on the same partition, " +
                 "confirming the default hash partitioner honours key-based routing.")
    public void sameKeyRoutesToSamePartition() {
        // TODO: Arrange — two TransactionEvents with identical accountId
        // TODO: Act    — produce both; consume both
        // TODO: Assert  — KafkaAssertions.assertTargetPartition(record1, record1.partition())
        // TODO:          assert record1.partition() == record2.partition()
    }

    @Test
    @Description("Verify Avro serialization: the consumed value is a typed SpecificRecord and " +
                 "all fields equal the original values written by the producer.")
    public void avroSerializationFidelity() {
        // TODO: Arrange — TransactionEventBuilder with explicit values for every field
        // TODO: Act    — produce and consume
        // TODO: Assert  — assert each field via KafkaAssertions.assertPayloadField
    }
}
