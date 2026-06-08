package com.example.kafkatest.spark;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * STUB — integration seam for Phase 3.
 *
 * How to wire in Phase 3:
 *   The .sh Spark submission script cannot be executed by cmd.exe or PowerShell.
 *   Use one of these two approaches depending on the target environment:
 *
 *   Git Bash (Windows dev box):
 *     new ProcessBuilder("C:\\Program Files\\Git\\bin\\bash.exe", "-c",
 *                        spec.scriptPath().toString() + " " + String.join(" ", spec.extraArgs()))
 *         .inheritIO().start();
 *
 *   WSL (Windows Subsystem for Linux, preferred for CI):
 *     new ProcessBuilder("wsl", "bash", "-c",
 *                        spec.scriptPath().toString() + " " + String.join(" ", spec.extraArgs()))
 *         .inheritIO().start();
 *
 *   After starting the process, implement awaitReady() by polling the Spark UI
 *   (e.g. GET http://localhost:4040/api/v1/applications) or by tailing logs.
 */
public class ShellSparkJobSubmitter implements SparkJobSubmitter { // class

    private static final Logger log = LoggerFactory.getLogger(ShellSparkJobSubmitter.class);

    @Override
    public void submit(SparkSubmitSpec spec) {
        // TODO: integration seam — replace with ProcessBuilder invocation of the real .sh
        throw new UnsupportedOperationException("integration seam — wire real .sh here");
    }

    @Override
    public void awaitReady(Duration timeout) {
        // TODO: integration seam — poll Spark UI or log file until streaming query is active
        throw new UnsupportedOperationException("integration seam — wire real .sh here");
    }

    @Override
    public void stop() {
        // TODO: integration seam — send SIGTERM to the Spark process and await termination
        throw new UnsupportedOperationException("integration seam — wire real .sh here");
    }
}
