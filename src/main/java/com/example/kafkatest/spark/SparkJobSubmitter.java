package com.example.kafkatest.spark;

import java.time.Duration;

public interface SparkJobSubmitter { // interface

    /** Submits the Spark job described by the given spec. Returns as soon as submission is dispatched. */
    void submit(SparkSubmitSpec spec);

    /** Blocks until the Spark job reports ready (e.g. streaming query started), or timeout elapses. */
    void awaitReady(Duration timeout);

    /** Signals the running Spark job to stop and waits for a clean shutdown. */
    void stop();
}
