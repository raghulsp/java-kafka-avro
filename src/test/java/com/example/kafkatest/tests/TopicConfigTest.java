package com.example.kafkatest.tests;

import com.example.kafkatest.admin.TopicManager;
import io.qameta.allure.Description;
import org.apache.kafka.clients.admin.TopicDescription;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TopicConfigTest extends BaseKafkaTest { // class

    @Test
    @Description("Verify the input topic exists and has the partition count and replication factor " +
                 "declared in kafka-test-config.yaml.")
    public void inputTopicHasCorrectPartitionCountAndRf() {
        // TODO: Arrange — TopicManager topicManager = new TopicManager(config)
        // TODO: Act    — TopicDescription desc = topicManager.describeTopic(config.getInputTopic())
        // TODO: Assert  — Assert.assertEquals(desc.partitions().size(), config.getPartitionCount())
        // TODO:          for each PartitionInfo: Assert.assertEquals(pi.replicas().length, config.getReplicationFactor())
    }

    @Test
    @Description("Verify the output topic exists and has the expected partition count and RF.")
    public void outputTopicHasCorrectPartitionCountAndRf() {
        // TODO: same pattern as inputTopicHasCorrectPartitionCountAndRf but for config.getOutputTopic()
    }

    @Test
    @Description("Verify the Dead Letter Topic (DLT) exists and is properly configured.")
    public void dltTopicExistsAndIsConfigured() {
        // TODO: Arrange — TopicManager topicManager = new TopicManager(config)
        // TODO: Act    — boolean exists = topicManager.topicExists(config.getDltTopic())
        // TODO: Assert  — Assert.assertTrue(exists, "DLT topic must exist: " + config.getDltTopic())
        // TODO:          optionally describe and assert partition count matches config
    }

    @Test
    @Description("Create and delete a transient topic to verify AdminClient has sufficient privileges " +
                 "and the cluster responds within the configured timeout.")
    public void adminClientCanCreateAndDeleteTopic() {
        // TODO: Arrange — choose a unique transient topic name (e.g. "test-admin-" + UUID)
        // TODO: Act    — TopicManager.createTopic(name, 1, (short) 1)
        // TODO:          assert topicManager.topicExists(name) == true
        // TODO:          topicManager.deleteTopic(name)
        // TODO: Assert  — topicManager.topicExists(name) == false after deletion
    }
}
