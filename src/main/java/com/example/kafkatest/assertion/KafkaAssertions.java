package com.example.kafkatest.assertion;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.testng.Assert;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class KafkaAssertions { // class

    private KafkaAssertions() {}

    // ── count assertions ──────────────────────────────────────────────────────

    public static <V extends SpecificRecord> void assertRecordCount(
            List<ConsumerRecord<String, V>> records, int expected) {
        Assert.assertEquals(records.size(), expected,
                "Record count mismatch: expected=" + expected + " actual=" + records.size());
    }

    /** Negative case: asserts the consumer collected no messages at all. */
    public static <V extends SpecificRecord> void assertNoMessages(
            List<ConsumerRecord<String, V>> records) {
        Assert.assertEquals(records.size(), 0,
                "Expected NO messages but found " + records.size() + " record(s)");
    }

    // ── key and routing assertions ────────────────────────────────────────────

    public static <V extends SpecificRecord> void assertMessageKey(
            ConsumerRecord<String, V> record, String expectedKey) {
        Assert.assertEquals(record.key(), expectedKey,
                "Message key mismatch: expected=" + expectedKey + " actual=" + record.key());
    }

    public static <V extends SpecificRecord> void assertTargetPartition(
            ConsumerRecord<String, V> record, int expectedPartition) {
        Assert.assertEquals(record.partition(), expectedPartition,
                "Message landed on wrong partition: expected=" + expectedPartition
                + " actual=" + record.partition());
    }

    // ── header assertions ─────────────────────────────────────────────────────

    public static <V extends SpecificRecord> void assertHeader(
            ConsumerRecord<String, V> record, String headerKey, String expectedValue) {
        Header h = record.headers().lastHeader(headerKey);
        Assert.assertNotNull(h, "Header '" + headerKey + "' not found in record");
        String actual = new String(h.value(), StandardCharsets.UTF_8);
        Assert.assertEquals(actual, expectedValue,
                "Header value mismatch for key='" + headerKey + "': expected=" + expectedValue
                + " actual=" + actual);
    }

    public static <V extends SpecificRecord> void assertHeaderPresent(
            ConsumerRecord<String, V> record, String headerKey) {
        Header h = record.headers().lastHeader(headerKey);
        Assert.assertNotNull(h, "Expected header '" + headerKey + "' to be present but it was absent");
    }

    // ── payload assertions ────────────────────────────────────────────────────

    /** Asserts a field value by name using the Avro schema's field index. */
    public static <V extends SpecificRecord> void assertPayloadField(
            V record, String fieldName, Object expectedValue) {
        int pos = record.getSchema().getField(fieldName).pos();
        Object actual = record.get(pos);
        Assert.assertEquals(actual, expectedValue,
                "Payload field '" + fieldName + "' mismatch: expected=" + expectedValue
                + " actual=" + actual);
    }

    // ── ordering assertion ────────────────────────────────────────────────────

    /** Asserts that records are ordered by strictly ascending offset within the list. */
    public static <V extends SpecificRecord> void assertMessagesOrdered(
            List<ConsumerRecord<String, V>> records) {
        long prevOffset = -1L;
        for (ConsumerRecord<String, V> r : records) {
            Assert.assertTrue(r.offset() > prevOffset,
                    "Out-of-order record: offset=" + r.offset() + " is not > previous=" + prevOffset);
            prevOffset = r.offset();
        }
    }
}
