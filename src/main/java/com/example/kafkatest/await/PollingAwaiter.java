package com.example.kafkatest.await;

import com.example.kafkatest.consumer.AvroEventConsumer;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/**
 * The sole waiting primitive in this framework.
 * NEVER use Thread.sleep — route all async assertions through this class.
 */
public class PollingAwaiter { // class

    private static final Logger log = LoggerFactory.getLogger(PollingAwaiter.class);

    private final Duration defaultTimeout;
    private final Duration defaultPollInterval;

    public PollingAwaiter(Duration defaultTimeout, Duration defaultPollInterval) {
        this.defaultTimeout      = defaultTimeout;
        this.defaultPollInterval = defaultPollInterval;
    }

    /** Waits up to the default timeout for {@code condition} to return {@code true}. */
    public void await(Callable<Boolean> condition) {
        await(condition, defaultTimeout, defaultPollInterval);
    }

    public void await(Callable<Boolean> condition, Duration timeout) {
        await(condition, timeout, defaultPollInterval);
    }

    public void await(Callable<Boolean> condition, Duration timeout, Duration pollInterval) {
        log.debug("Awaiting condition (timeout={} poll={})", timeout, pollInterval);
        factory(timeout, pollInterval).until(condition);
    }

    /**
     * Repeatedly polls the consumer until at least {@code expectedCount} records
     * have been accumulated, or the default timeout expires.
     */
    public void awaitCount(AvroEventConsumer<?> consumer, int expectedCount, String... topics) {
        awaitCount(consumer, expectedCount, defaultTimeout, topics);
    }

    public void awaitCount(AvroEventConsumer<?> consumer, int expectedCount,
                           Duration timeout, String... topics) {
        log.debug("Awaiting {} records on topics={}", expectedCount, (Object) topics);
        factory(timeout, defaultPollInterval).until(() -> {
            consumer.poll(defaultPollInterval.dividedBy(2));
            return consumer.getCollected().size() >= expectedCount;
        });
    }

    /**
     * Polls the consumer for {@code checkWindow} and returns.
     * Call {@code KafkaAssertions.assertNoMessages} on the result to confirm absence.
     * The window must be long enough to be confident no messages are in-flight.
     */
    public void awaitAbsence(AvroEventConsumer<?> consumer, Duration checkWindow) {
        log.debug("Observing consumer for {} to confirm message absence", checkWindow);
        consumer.poll(checkWindow);
    }

    private ConditionFactory factory(Duration timeout, Duration pollInterval) {
        return Awaitility.await()
                .atMost(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .pollInterval(pollInterval.toMillis(), TimeUnit.MILLISECONDS)
                .ignoreExceptions();
    }
}
