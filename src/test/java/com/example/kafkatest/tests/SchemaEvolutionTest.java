package com.example.kafkatest.tests;

import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.schema.SchemaRegistryManager;
import io.qameta.allure.Description;
import org.apache.avro.Schema;
import org.testng.annotations.Test;

public class SchemaEvolutionTest extends BaseKafkaTest { // class

    @Test
    @Description("Register v1 TransactionEvent schema, then register the v2-compatible schema " +
                 "(adds optional 'metadata' field with null default); assert BACKWARD compatibility passes.")
    public void backwardCompatibleFieldAdditionIsAccepted() {
        // TODO: Arrange — register v1 = TransactionEvent.SCHEMA$
        // TODO:          load v2-compatible from src/test/resources/avro/transaction-event-v2-compatible.avsc
        // TODO: Act    — SchemaRegistryManager.assertBackwardCompatible(subject, v2Schema)
        // TODO: Assert  — no AssertionError thrown (backward compatibility holds)
    }

    @Test
    @Description("Register v1 TransactionEvent schema; attempt to register an incompatible v2 " +
                 "(adds mandatory 'riskScore' field, no default); assert the registry rejects it.")
    public void incompatibleSchemaIsRejectedByRegistry() {
        // TODO: Arrange — register v1 = TransactionEvent.SCHEMA$ with BACKWARD mode
        // TODO:          load v2-incompatible from src/test/resources/avro/transaction-event-v2-incompatible.avsc
        // TODO: Act + Assert — SchemaRegistryManager.registerExpectingRejection(subject, v2IncompatibleSchema)
        // TODO:               (method asserts isCompatible() == false)
    }

    @Test
    @Description("Verify an old-schema consumer can read messages written by the new (v2-compatible) " +
                 "producer schema — forward-compatible read scenario.")
    public void forwardCompatibleReadByOldSchemaConsumer() {
        // TODO: Arrange — register v2-compatible schema on producer side
        // TODO:          configure consumer with v1 schema (specific.avro.reader = false, use generic record)
        // TODO: Act    — produce a v2 message; consume with v1 reader
        // TODO: Assert  — v1 reader can deserialize; 'metadata' field absent / null in generic record
    }
}
