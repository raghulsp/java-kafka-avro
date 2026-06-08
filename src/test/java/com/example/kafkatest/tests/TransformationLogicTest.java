package com.example.kafkatest.tests;

import com.example.kafkatest.assertion.KafkaAssertions;
import com.example.kafkatest.avro.NotificationEvent;
import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.consumer.AvroEventConsumer;
import com.example.kafkatest.data.TransactionEventBuilder;
import com.example.kafkatest.producer.AvroEventProducer;
import com.example.kafkatest.spark.ShellSparkJobSubmitter;
import com.example.kafkatest.spark.SparkJobSubmitter;
import com.example.kafkatest.spark.SparkSubmitSpec;
import io.qameta.allure.Description;
import org.testng.annotations.Test;

import java.time.Duration;

public class TransformationLogicTest extends BaseKafkaTest { // class

    @Test
    @Description("POSITIVE CASE — Produce a TransactionEvent with amount > notification_threshold; " +
                 "verify the Spark job emits exactly one NotificationEvent on the output topic " +
                 "with sourceTransactionId matching the input event.")
    public void aboveThresholdTriggersOneNotification() {
        // TODO: Arrange — build event = TransactionEventBuilder.aTransaction()
        // TODO:                            .aboveThreshold(config.getNotificationThreshold()).build()
        // TODO:          SparkJobSubmitter spark = new ShellSparkJobSubmitter();
        // TODO:          spark.submit(SparkSubmitSpec.of(scriptPath));    // TODO: integration seam
        // TODO:          spark.awaitReady(Duration.ofSeconds(60));        // TODO: integration seam
        // TODO:          AvroEventConsumer<NotificationEvent> consumer = new AvroEventConsumer<>(config)
        // TODO:          consumer.subscribe(config.getOutputTopic())
        // TODO: Act    — produce event to input topic; flush
        // TODO:          awaiter.awaitCount(consumer, 1, config.getOutputTopic())
        // TODO: Assert  — KafkaAssertions.assertRecordCount(consumer.getCollected(), 1)
        // TODO:          KafkaAssertions.assertPayloadField(notification, "sourceTransactionId", event.getTransactionId())
    }

    @Test
    @Description("NEGATIVE CASE — Produce a TransactionEvent with amount <= notification_threshold; " +
                 "verify the Spark job emits NO NotificationEvent on the output topic. " +
                 "This guards against false-positive notifications.")
    public void belowThresholdProducesNoNotification() {
        // TODO: Arrange — build event = TransactionEventBuilder.aTransaction()
        // TODO:                            .belowThreshold(config.getNotificationThreshold()).build()
        // TODO:          start Spark job (integration seam)
        // TODO:          subscribe consumer to output topic
        // TODO: Act    — produce event; flush
        // TODO:          awaiter.awaitAbsence(consumer, Duration.ofSeconds(15))
        // TODO: Assert  — KafkaAssertions.assertNoMessages(consumer.getCollected())
    }
}
