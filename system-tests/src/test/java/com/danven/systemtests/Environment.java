package com.danven.systemtests;

import org.testcontainers.DockerClientFactory;

import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;

/** The machine a timed run used, recorded with its results (brief section 7). */
final class Environment {
    private Environment() {}

    static Map<String, Object> describe() {
        var env = new LinkedHashMap<String, Object>();
        env.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        env.put("cpus", Runtime.getRuntime().availableProcessors());
        var os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean memory) {
            env.put("memoryGb", Math.round(memory.getTotalMemorySize() / 1e9 * 10) / 10.0);
        }
        env.put("java", System.getProperty("java.version"));
        try {
            var docker = DockerClientFactory.instance().client().versionCmd().exec();
            env.put("docker", docker.getVersion() + " (" + docker.getOperatingSystem() + ")");
        } catch (RuntimeException unavailable) {
            env.put("docker", "unknown");
        }
        env.put("broker", "single apache/kafka:4.3.2, plaintext");
        env.put("serviceHeap", "-Xmx256m");
        return env;
    }
}
