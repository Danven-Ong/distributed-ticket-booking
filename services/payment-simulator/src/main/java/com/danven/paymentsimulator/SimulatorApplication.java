package com.danven.paymentsimulator;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.util.concurrent.CountDownLatch;

/** Runs only the simulator HTTP server, without booking/authentication application components. */
public final class SimulatorApplication {
    private SimulatorApplication() {}

    public static void main(String[] args) throws Exception {
        run();
    }

    public static void run() throws Exception {
        var config = new HikariConfig();
        config.setJdbcUrl(required("SIMULATOR_DB_URL"));
        config.setUsername(required("SIMULATOR_DB_USER"));
        config.setPassword(required("SIMULATOR_DB_PASSWORD"));
        config.setMaximumPoolSize(5);
        config.setConnectionTimeout(5000);
        var source = new HikariDataSource(config);
        var server =
                new SimulatorServer(
                        source,
                        Integer.parseInt(System.getenv().getOrDefault("SIMULATOR_PORT", "8081")),
                        required("SIMULATOR_TOKEN"),
                        Boolean.parseBoolean(System.getenv().getOrDefault("SIMULATOR_FAULTS_ENABLED", "false")),
                        Integer.parseInt(System.getenv().getOrDefault("SIMULATOR_RESPONSE_DELAY_MS", "0")));
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    server.close();
                                    source.close();
                                }));
        new CountDownLatch(1).await();
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + name);
        }
        return value;
    }
}
