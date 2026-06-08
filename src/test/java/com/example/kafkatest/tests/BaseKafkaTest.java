package com.example.kafkatest.tests;

import com.example.kafkatest.await.PollingAwaiter;
import com.example.kafkatest.config.KafkaTestConfig;
import com.example.kafkatest.environment.KafkaEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterSuite;
import org.testng.annotations.BeforeSuite;

import java.time.Duration;

public abstract class BaseKafkaTest { // class

    private static final Logger log = LoggerFactory.getLogger(BaseKafkaTest.class);

    protected static KafkaTestConfig  config;
    protected static KafkaEnvironment environment;
    protected static PollingAwaiter   awaiter;

    @BeforeSuite(alwaysRun = true)
    public void startEnvironment() {
        // TODO: integration seam — uncomment the three lines below when containers are ready to run
        // environment = new KafkaEnvironment();
        // environment.start();
        config = KafkaTestConfig.load();
        // config = environment.overlayConfig(config);   // TODO: integration seam

        awaiter = new PollingAwaiter(
                Duration.ofMillis(config.getAwaitTimeoutMs()),
                Duration.ofMillis(config.getAwaitPollIntervalMs()));

        log.info("Suite setup complete (containers NOT started — Phase 1 scaffolding pass)");
    }

    @AfterSuite(alwaysRun = true)
    public void stopEnvironment() {
        // TODO: integration seam — uncomment when containers are started
        // if (environment != null && environment.isStarted()) environment.stop();
        log.info("Suite teardown complete");
    }
}
