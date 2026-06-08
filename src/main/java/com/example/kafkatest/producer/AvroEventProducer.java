package com.example.kafkatest.producer;

import com.example.kafkatest.config.KafkaTestConfig;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;

public class AvroEventProducer<V extends SpecificRecord> implements AutoCloseable { // class

    private static final Logger log = LoggerFactory.getLogger(AvroEventProducer.class);

    private final KafkaProducer<String, V> producer;

    public AvroEventProducer(KafkaTestConfig config) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, config.getSchemaRegistryUrl());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, "3");
        this.producer = new KafkaProducer<>(props);
    }

    /** Fire-and-forget send without headers. */
    public void send(String topic, String key, V value) {
        send(topic, key, value, Map.of());
    }

    /** Fire-and-forget send with string headers. Headers are encoded as UTF-8 bytes. */
    public void send(String topic, String key, V value, Map<String, String> headers) {
        RecordHeaders recordHeaders = new RecordHeaders();
        headers.forEach((k, v) -> recordHeaders.add(k, v.getBytes(StandardCharsets.UTF_8)));

        ProducerRecord<String, V> record = new ProducerRecord<>(topic, null, key, value, recordHeaders);
        producer.send(record, (metadata, ex) -> {
            if (ex != null) {
                log.error("Send failed topic={} key={}", topic, key, ex);
            } else {
                log.debug("Sent topic={} partition={} offset={}", metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    /** Sends and flushes synchronously before returning. Useful when tests need immediate visibility. */
    public void sendAndFlush(String topic, String key, V value) {
        sendAndFlush(topic, key, value, Map.of());
    }

    public void sendAndFlush(String topic, String key, V value, Map<String, String> headers) {
        send(topic, key, value, headers);
        producer.flush();
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
