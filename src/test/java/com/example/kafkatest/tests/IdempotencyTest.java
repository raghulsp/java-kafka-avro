package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.NotificationEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

public class IdempotencyTest extends BaseKafkaTest { // class

    @Test
    @Description("Produce the same TransactionEvent twice (simulating a producer retry / duplicate delivery); " +
                 "verify the Spark job emits exactly one NotificationEvent — not two — " +
                 "confirming idempotent processing by the streaming job.")
    public void duplicateInputEventProducesExactlyOneNotification() {
        // TODO: Arrange — build event with a fixed transactionId
        // TODO:          start Spark job (integration seam)
        // TODO:          subscribe consumer to output topic
        // TODO: Act    — produce the same event twice (same transactionId, same key); flush
        // TODO:          awaiter.awaitCount(consumer, 1, config.getOutputTopic())
        // TODO:          awaiter.awaitAbsence(consumer, Duration.ofSeconds(10)) — ensure no second event arrives
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumer.getCollected(), 1)
    }

    @Test
    @Description("Verify producer idempotence config (enable.idempotence=true) prevents " +
                 "duplicate records at the broker level when the network forces a retry.")
    public void producerIdempotencePreventsBrokerLevelDuplicates() {
        // TODO: Arrange — configure AvroEventProducer with enable.idempotence=true (already default)
        // TODO: Act    — produce a message; simulate retry by sending same record again
        // TODO: Assert  — only one record with that transactionId is found on the topic
        // TODO:          (may require inspecting offsets or transaction markers)
    }
}
