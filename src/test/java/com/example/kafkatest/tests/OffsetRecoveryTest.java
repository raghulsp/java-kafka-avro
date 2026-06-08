package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class OffsetRecoveryTest extends BaseKafkaTest { // class

    @Test
    @Description("Produce N events, consume and commit half of them, then simulate a consumer restart " +
                 "by creating a new AvroEventConsumer with the same group ID; " +
                 "verify that only the uncommitted half is reprocessed (resume from committed offset).")
    public void consumerResumesFromCommittedOffset() {
        // TODO: Arrange — produce N=6 events; subscribe consumer-A (same group) to input topic
        // TODO:          awaiter.awaitCount(consumerA, 3); consumerA.commitSync()
        // TODO:          close consumerA
        // TODO: Act    — create consumerB with same groupId; subscribe to same topic
        // TODO:          awaiter.awaitCount(consumerB, 3)  // should resume at offset 3
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumerB.getCollected(), 3)
        // TODO:          verify record offsets start at 3 (not 0)
    }

    @Test
    @Description("Verify the Spark Structured Streaming job resumes from its checkpoint directory " +
                 "after a simulated restart — no event is reprocessed and no event is skipped. " +
                 "Note: requires integration seam (ShellSparkJobSubmitter) to be wired in Phase 3.")
    public void sparkCheckpointResumesWithoutGapOrDuplicate() {
        // TODO: Arrange — configure Spark checkpoint dir; start job; produce events; stop job
        // TODO:          produce additional events while job is stopped
        // TODO: Act    — restart Spark job pointing at same checkpoint dir (integration seam)
        // TODO:          await notifications for the additional events
        // TODO: Assert  — no duplicate notifications; notifications count == additional events count
        // TODO:          (requires SparkJobSubmitter.submit / awaitReady — TODO: integration seam)
    }
}
