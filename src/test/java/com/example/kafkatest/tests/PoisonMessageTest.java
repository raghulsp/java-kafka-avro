package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class PoisonMessageTest extends BaseKafkaTest { // class

    @Test
    @Description("Produce a malformed (non-Avro) byte payload to the input topic; " +
                 "verify the Spark job routes it to the Dead Letter Topic (DLT) " +
                 "rather than crashing or blocking the main consumer.")
    public void malformedMessageRoutedToDlt() {
        // TODO: Arrange — produce raw bytes (not valid Avro) to input topic via plain KafkaProducer<String, byte[]>
        // TODO:          subscribe dltConsumer to config.getDltTopic()
        // TODO:          subscribe outputConsumer to config.getOutputTopic()
        // TODO: Act    — await DLT consumer to receive 1 record
        // TODO: Assert  — KafkaAssertions.assertRecordCount(dltConsumer.getCollected(), 1)
        // TODO:          KafkaAssertions.assertNoMessages(outputConsumer.getCollected())
    }

    @Test
    @Description("After a poison message is sent to the DLT, produce a valid TransactionEvent " +
                 "and verify the Spark streaming query resumes processing normally " +
                 "(the poison message does not permanently stall the pipeline).")
    public void consumerProgressContinuesAfterPoisonMessage() {
        // TODO: Arrange — send poison message first (see malformedMessageRoutedToDlt above)
        // TODO:          then build a valid above-threshold TransactionEvent
        // TODO: Act    — produce valid event; await notification on output topic
        // TODO: Assert  — KafkaAssertions.assertRecordCount(outputConsumer.getCollected(), 1)
        // TODO:          (pipeline recovered and processed the valid message)
    }
}
