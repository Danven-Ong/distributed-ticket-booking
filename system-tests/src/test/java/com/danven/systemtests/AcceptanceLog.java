package com.danven.systemtests;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Instant;

/** One line per measured result, appended to {@code .cache/system-tests/results.log} and printed. */
final class AcceptanceLog {
    private AcceptanceLog() {}

    static synchronized void line(String scenario, String result) {
        String line = Instant.now() + " " + scenario + " " + result;
        System.out.println("[result] " + line);
        try {
            var file = SystemPaths.root().resolve(".cache/system-tests/results.log");
            Files.createDirectories(file.getParent());
            Files.writeString(file, line + System.lineSeparator(), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
