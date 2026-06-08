package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class RoundTripTest extends BaseKafkaTest { // class

    @Test
    @Description("Produce a single TransactionEvent to the input topic and consume it back; " +
                 "verify the record deserializes to an identical object (end-to-end serde round-trip).")
    public void singleEventRoundTrip() {
        // TODO: Arrange — build a TransactionEvent with TransactionEventBuilder.aTransaction()
        // TODO: Act    — AvroEventProducer.sendAndFlush(config.getInputTopic(), accountId, event)
        // TODO:          subscribe AvroEventConsumer to input topic
        // TODO:          awaiter.awaitCount(consumer, 1, config.getInputTopic())
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumer.getCollected(), 1)
        // TODO:          KafkaAssertions.assertPayloadField(record.value(), "transactionId", expectedId)
        // TODO:          KafkaAssertions.assertPayloadField(record.value(), "amount", expectedAmount)
    }

    @Test
    @Description("Produce N events in rapid succession and consume all N back; " +
                 "confirms there is no message loss in the round-trip under basic load.")
    public void multipleEventsRoundTrip() {
        // TODO: Arrange — build a list of N TransactionEvents with distinct transactionIds
        // TODO: Act    — produce all N via AvroEventProducer; flush
        // TODO:          subscribe consumer; awaiter.awaitCount(consumer, N)
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumer.getCollected(), N)
    }
}
