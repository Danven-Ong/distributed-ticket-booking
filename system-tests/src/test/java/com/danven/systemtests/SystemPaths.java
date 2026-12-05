package com.danven.systemtests;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/** Repository root, the JVM that launches services, and a per-run working folder under {@code .cache}. */
final class SystemPaths {
    private SystemPaths() {}

    static Path root() {
        return Path.of(System.getProperty("repository.root", "..")).toAbsolutePath().normalize();
    }

    static String java() {
        return Path.of(
                        System.getProperty("java.home"),
                        "bin",
                        System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java")
                .toString();
    }

    /**
     * @param area {@code system-tests} or {@code acceptance}
     * @param name scenario name
     * @return a new, empty folder for this run's logs, markers and reports
     */
    static Path run(String area, String name) throws IOException {
        var stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        var dir = root().resolve(Path.of(".cache", area, stamp + "-" + name));
        Files.createDirectories(dir);
        return dir;
    }
}
