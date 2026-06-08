package com.example.kafkatest.admin;

import com.example.kafkatest.config.KafkaTestConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class TopicManager implements AutoCloseable { // class

    private static final Logger log = LoggerFactory.getLogger(TopicManager.class);

    private final AdminClient adminClient;

    public TopicManager(KafkaTestConfig config) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");
        this.adminClient = AdminClient.create(props);
    }

    /** Creates a topic with explicit partition count and replication factor. Never relies on auto-create. */
    public void createTopic(String name, int partitions, short replicationFactor) {
        NewTopic topic = new NewTopic(name, partitions, replicationFactor);
        try {
            adminClient.createTopics(List.of(topic)).all().get();
            log.info("Created topic name={} partitions={} rf={}", name, partitions, replicationFactor);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted creating topic: " + name, e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to create topic: " + name, e.getCause());
        }
    }

    /** Convenience overload — uses partition count and RF from config. */
    public void createTopic(String name, KafkaTestConfig config) {
        createTopic(name, config.getPartitionCount(), config.getReplicationFactor());
    }

    public void deleteTopic(String name) {
        try {
            adminClient.deleteTopics(List.of(name)).all().get();
            log.info("Deleted topic name={}", name);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted deleting topic: " + name, e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to delete topic: " + name, e.getCause());
        }
    }

    public TopicDescription describeTopic(String name) {
        try {
            Map<String, TopicDescription> result =
                    adminClient.describeTopics(List.of(name)).allTopicNames().get();
            return result.get(name);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted describing topic: " + name, e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to describe topic: " + name, e.getCause());
        }
    }

    public boolean topicExists(String name) {
        try {
            Set<String> names = adminClient.listTopics().names().get();
            return names.contains(name);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to list topics", e.getCause());
        }
    }

    @Override
    public void close() {
        adminClient.close();
    }
}
