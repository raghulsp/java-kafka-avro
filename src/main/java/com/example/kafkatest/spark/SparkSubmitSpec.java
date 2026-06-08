package com.example.kafkatest.spark;

import java.nio.file.Path;
import java.util.List;

/** Immutable descriptor for a Spark job submission. */
public record SparkSubmitSpec(Path scriptPath, List<String> extraArgs) { // class

    public static SparkSubmitSpec of(Path scriptPath, String... args) {
        return new SparkSubmitSpec(scriptPath, List.of(args));
    }
}
