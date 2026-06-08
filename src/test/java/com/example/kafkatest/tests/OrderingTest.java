package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class OrderingTest extends BaseKafkaTest { // class

    @Test
    @Description("Produce N messages with the same key (same accountId) to a single-partition topic; " +
                 "consume them back and verify offsets are strictly ascending — " +
                 "Kafka guarantees ordering within a partition for a given key.")
    public void sameKeyMessagesAreOrderedWithinPartition() {
        // TODO: Arrange — produce N=10 TransactionEvents with the same accountId (same key → same partition)
        // TODO:          use a single-partition test topic or assert all land on partition 0
        // TODO: Act    — consume all N events
        // TODO:          awaiter.awaitCount(consumer, N)
        // TODO: Assert  — KafkaAssertions.assertMessagesOrdered(consumer.getCollected())
    }

    @Test
    @Description("Verify that two messages with different keys can land on different partitions, " +
                 "confirming the partitioner distributes keys correctly " +
                 "(ordering is per-partition, not global).")
    public void differentKeysCanLandOnDifferentPartitions() {
        // TODO: Arrange — produce message-A with key="acct-A" and message-B with key="acct-B"
        // TODO: Act    — consume both; record their partitions
        // TODO: Assert  — at least assert partitions are valid (>= 0 and < partitionCount)
        // TODO:          (different partitions is likely but not guaranteed with only 2 keys)
    }
}
