package com.example.kafkatest.consumer;

import com.example.kafkatest.config.KafkaTestConfig;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

public class AvroEventConsumer<V extends SpecificRecord> implements AutoCloseable { // class

    private static final Logger log = LoggerFactory.getLogger(AvroEventConsumer.class);

    private final KafkaConsumer<String, V> consumer;
    private final Duration                 defaultPollTimeout;
    private final List<ConsumerRecord<String, V>> collected = new ArrayList<>();

    public AvroEventConsumer(KafkaTestConfig config) {
        this(config, "test-consumer-" + UUID.randomUUID());
    }

    @SuppressWarnings("unchecked")
    public AvroEventConsumer(KafkaTestConfig config, String groupId) {
        this.defaultPollTimeout = Duration.ofMillis(config.getConsumerTimeoutMs());

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, config.getSchemaRegistryUrl());
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        this.consumer = new KafkaConsumer<>(props);
    }

    public void subscribe(String... topics) {
        consumer.subscribe(List.of(topics));
    }

    /** Polls once using the default consumer timeout from config. */
    public List<ConsumerRecord<String, V>> poll() {
        return poll(defaultPollTimeout);
    }

    public List<ConsumerRecord<String, V>> poll(Duration timeout) {
        ConsumerRecords<String, V> batch = consumer.poll(timeout);
        List<ConsumerRecord<String, V>> result = new ArrayList<>();
        batch.forEach(result::add);
        collected.addAll(result);
        log.debug("Polled {} records; total collected={}", result.size(), collected.size());
        return Collections.unmodifiableList(result);
    }

    /** Polls once and returns all records accumulated so far (current batch + all previous batches). */
    public List<ConsumerRecord<String, V>> drain() {
        poll();
        return Collections.unmodifiableList(collected);
    }

    public List<ConsumerRecord<String, V>> getCollected() {
        return Collections.unmodifiableList(collected);
    }

    public void clearCollected() {
        collected.clear();
    }

    public void commitSync() {
        consumer.commitSync();
    }

    /** Exposes the raw KafkaConsumer for advanced operations (e.g. lag measurement, seek). */
    public KafkaConsumer<String, V> rawConsumer() {
        return consumer;
    }

    @Override
    public void close() {
        consumer.close();
    }
}
