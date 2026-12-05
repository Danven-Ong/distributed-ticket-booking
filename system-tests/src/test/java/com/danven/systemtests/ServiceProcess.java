package com.danven.systemtests;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One service started from its packaged jar as a separate JVM. The port is fixed for the life of the stack, so other
 * services keep their configured URLs across restarts; a start that loses the port race is retried.
 */
final class ServiceProcess {
    enum Kind {
        SIMULATOR("payment-simulator", "payment-simulator", "/health"),
        INVENTORY("inventory", "inventory-service", "/actuator/health/readiness"),
        PAYMENT("payment", "payment-service", "/actuator/health/readiness"),
        REPORTING("reporting", "reporting-service", "/actuator/health/readiness"),
        BOOKING("booking", "booking-service", "/actuator/health/readiness");

        final String directory;
        final String artifact;
        final String health;

        Kind(String directory, String artifact, String health) {
            this.directory = directory;
            this.artifact = artifact;
            this.health = health;
        }
    }

    final Kind kind;
    final Path logs;
    private final Map<String, String> environment = new LinkedHashMap<>();
    private final Map<String, String> arguments = new LinkedHashMap<>();
    private int port;
    private Process process;
    private Path log;
    private int starts;

    ServiceProcess(Kind kind, Path logs) throws IOException {
        this.kind = kind;
        this.logs = logs;
        this.port = freePort();
    }

    static int freePort() throws IOException {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    int port() {
        return port;
    }

    String base() {
        return "http://localhost:" + port;
    }

    ServiceProcess env(String name, String value) {
        environment.put(name, value);
        return this;
    }

    /** Sets {@code --name=value}; a null value removes it. */
    ServiceProcess arg(String name, String value) {
        if (value == null) {
            arguments.remove(name);
        } else {
            arguments.put(name, value);
        }
        return this;
    }

    boolean alive() {
        return process != null && process.isAlive();
    }

    Path log() {
        return log;
    }

    /**
     * Starts and waits for health. Before the first successful start (nothing depends on the port yet) a lost port race
     * moves to a new port; afterwards the same port is retried.
     *
     * @param mayMove whether another free port may be chosen
     */
    void start(boolean mayMove) throws Exception {
        for (int attempt = 1; ; attempt++) {
            launch();
            if (awaitHealthy(Duration.ofSeconds(90))) {
                return;
            }
            String output = Files.exists(log) ? Files.readString(log) : "";
            stopNow();
            boolean portRace = output.contains("already in use") || output.contains("Address already in use");
            if (!portRace || attempt == 3) {
                throw new IllegalStateException(kind + " failed to become healthy; inspect " + log);
            }
            if (mayMove) {
                port = freePort();
            } else {
                Thread.sleep(2000);
            }
        }
    }

    private void launch() throws IOException {
        var jar =
                SystemPaths.root()
                        .resolve(Path.of("services", kind.directory, "target", kind.artifact + "-0.0.1-SNAPSHOT.jar"));
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("Package the services before system tests (mvnw package): " + jar);
        }
        var command = new ArrayList<>(List.of(SystemPaths.java(), "-Xmx256m", "-jar", jar.toString()));
        arguments.forEach((name, value) -> command.add("--" + name + "=" + value));
        Files.createDirectories(logs);
        log = logs.resolve(kind.name().toLowerCase() + "-" + (++starts) + ".log");
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().putAll(environment);
        builder.environment().put("SERVER_PORT", Integer.toString(port));
        builder.environment().put("SIMULATOR_PORT", Integer.toString(port));
        process = builder.start();
    }

    /** @return true once the health endpoint answers 200; false if the process exits or the time runs out */
    boolean awaitHealthy(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build()) {
            while (System.nanoTime() < deadline && process.isAlive()) {
                try {
                    var response =
                            client.send(
                                    HttpRequest.newBuilder(URI.create(base() + kind.health))
                                            .timeout(Duration.ofSeconds(2))
                                            .GET()
                                            .build(),
                                    HttpResponse.BodyHandlers.discarding());
                    if (response.statusCode() == 200) {
                        return true;
                    }
                } catch (IOException notYet) {
                    // starting
                }
                Thread.sleep(200);
            }
        }
        return false;
    }

    /**
     * @param timeout how long to wait
     * @return the exit code once the process has ended by itself
     */
    int awaitExit(Duration timeout) throws InterruptedException {
        if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException(kind + " did not exit within " + timeout + "; inspect " + log);
        }
        return process.exitValue();
    }

    /** Ends the JVM at once, like a killed container: no shutdown hooks, no graceful drain. */
    void stopNow() throws InterruptedException {
        if (process != null && process.isAlive()) {
            process.destroyForcibly();
            process.waitFor(15, TimeUnit.SECONDS);
        }
    }
}
