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

    private static final Set<Integer> handedOut = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * A free port for a service started later. Chosen below the operating system's ephemeral range (Linux starts it at
     * 32768), where Docker's published ports and outgoing connections are allocated, so nothing else is likely to take
     * it before the service binds; never the same port twice in one run. {@link #start} still retries a port race.
     */
    static int port() throws Exception {
        var random = java.util.concurrent.ThreadLocalRandom.current();
        for (int attempt = 0; attempt < 200; attempt++) {
            int candidate = 20000 + random.nextInt(12000);
            if (!handedOut.add(candidate)) {
                continue;
            }
            try (var socket = new ServerSocket(candidate)) {
                return candidate;
            } catch (java.io.IOException taken) {
                handedOut.remove(candidate);
            }
        }
        throw new IllegalStateException("No free test port in 20000-31999");
    }

    /**
     * Starts a service on {@code port} and waits for it to be healthy. If another process took the port first, waits
     * and tries the same port again (callers have already given it to other services), up to three times.
     */
    static Process start(String service, int port, Map<String, String> environment, String health, String... arguments)
            throws Exception {
        for (int attempt = 1; ; attempt++) {
            var log = repositoryRoot()
                    .resolve(Path.of(".cache", "service-tests", service + "-" + port + "-" + System.nanoTime() + ".log"));
            var process = launch(service, port, environment, health, log, arguments);
            if (process != null) {
                return process;
            }
            String output = Files.exists(log) ? Files.readString(log) : "";
            if (!output.contains("already in use") || attempt == 3) {
                throw new IllegalStateException(service + " failed to become healthy; inspect " + log);
            }
            Thread.sleep(2000);
        }
    }

    /** One launch; null when the process exited or never became healthy (it is stopped). */
    private static Process launch(
            String service, int port, Map<String, String> environment, String health, Path log, String... arguments)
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
        Files.createDirectories(log.getParent());
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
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
        stop(process);
        processes.remove(process);
        return null;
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
