package com.danven.ticketbooking;

import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Black-box fixtures launch separately built executables; no service implementation classes are on the booking
 * classpath.
 */
final class ServiceProcesses {
    static Path repositoryRoot() {
        return Path.of(System.getProperty("repository.root")).toAbsolutePath().normalize();
    }

    private static final List<Process> processes = new ArrayList<>();

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(ServiceProcesses::stopAll));
    }

    static int port() throws Exception {
        try (var socket = new java.net.ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    static Process start(String service, int port, Map<String, String> environment, String health, String... arguments)
            throws Exception {
        String artifact =
                switch (service) {
                    case "payment" -> "payment-service";
                    case "inventory" -> "inventory-service";
                    case "booking" -> "booking-service";
                    default -> "payment-simulator";
                };
        var jar = repositoryRoot().resolve(Path.of("services", service, "target", artifact + "-0.0.1-SNAPSHOT.jar"));
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("Build standalone services before integration tests: " + jar);
        }
        var command =
                new ArrayList<>(
                        List.of(
                                Path.of(
                                                System.getProperty("java.home"),
                                                "bin",
                                                System.getProperty("os.name").startsWith("Windows")
                                                        ? "java.exe"
                                                        : "java")
                                        .toString(),
                                "-Xmx192m",
                                "-jar",
                                jar.toString()));
        command.addAll(List.of(arguments));
        var logs = repositoryRoot().resolve(Path.of(".cache", "service-tests"));
        Files.createDirectories(logs);
        var builder =
                new ProcessBuilder(command)
                        .redirectErrorStream(true)
                        .redirectOutput(logs.resolve(service + "-" + port + "-" + System.nanoTime() + ".log").toFile());
        builder.environment().putAll(environment);
        builder.environment().put("SERVER_PORT", Integer.toString(port));
        builder.environment().put("SIMULATOR_PORT", Integer.toString(port));
        Process process = builder.start();
        processes.add(process);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build()) {
            while (System.nanoTime() < deadline && process.isAlive()) {
                try {
                    if (client.send(
                                            HttpRequest.newBuilder(URI.create("http://localhost:" + port + health))
                                                    .timeout(Duration.ofSeconds(1))
                                                    .GET()
                                                    .build(),
                                            HttpResponse.BodyHandlers.discarding())
                                    .statusCode()
                            == 200) {
                        return process;
                    }
                } catch (java.io.IOException ignored) {
                }
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException(service + " failed to become healthy; inspect " + logs);
    }

    static void stop(Process process) {
        if (process == null) {
            return;
        }
        process.destroy();
        try {
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }

    static void stopAll() {
        for (var process : processes) {
            stop(process);
        }
    }

    private ServiceProcesses() {}
}
