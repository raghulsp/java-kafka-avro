package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class ConsumerLagThroughputTest extends BaseKafkaTest { // class

    private static final int BURST_SIZE = 500;

    @Test
    @Description("Produce a burst of " + BURST_SIZE + " TransactionEvents to the input topic; " +
                 "verify all " + BURST_SIZE + " are consumed within the configured await timeout — " +
                 "confirms the pipeline sustains a baseline throughput SLA.")
    public void burstOfEventsAllConsumedWithinTimeout() {
        // TODO: Arrange — build BURST_SIZE TransactionEvents with distinct transactionIds
        // TODO:          subscribe consumer to input topic
        // TODO: Act    — produce all BURST_SIZE events; flush
        // TODO:          awaiter.awaitCount(consumer, BURST_SIZE) — uses config.getAwaitTimeoutMs()
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumer.getCollected(), BURST_SIZE)
    }

    @Test
    @Description("After a burst of events is fully consumed, verify that consumer group lag " +
                 "drops to zero using AdminClient.listConsumerGroupOffsets vs. end offsets comparison.")
    public void lagDrainsToZeroAfterBurst() {
        // TODO: Arrange — produce BURST_SIZE events; await full consumption
        // TODO: Act    — fetch endOffsets via consumer.rawConsumer().endOffsets(partitions)
        // TODO:          fetch committed offsets via AdminClient.listConsumerGroupOffsets(groupId)
        // TODO: Assert  — for every partition: committedOffset == endOffset (lag == 0)
    }
}
