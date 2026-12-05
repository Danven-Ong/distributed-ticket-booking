package com.danven.systemtests;

import java.time.Duration;

/**
 * One stack for the fast suite, started on first use and stopped when the test JVM ends. Scenarios isolate themselves
 * by occurrence and customer, and restore any service they crash or stop. Timed acceptance scenarios start their own
 * stack so measurements never share a broker or databases with other work.
 */
final class SharedStack {
    private static ServiceStack stack;

    private SharedStack() {}

    static synchronized ServiceStack get() throws Exception {
        if (stack == null) {
            stack = new ServiceStack(SystemPaths.run("system-tests", "fast"), Duration.ofSeconds(2)).start();
            ServiceStack started = stack;
            Runtime.getRuntime().addShutdownHook(new Thread(started::close));
        }
        return stack;
    }

    /**
     * Stops the shared stack if one is running, so a timed scenario never runs beside it: two stacks at once exhaust a
     * 16 GB workstation and would distort the measurements. A later {@link #get()} starts a fresh one.
     */
    static synchronized void release() {
        if (stack != null) {
            stack.close();
            stack = null;
        }
    }
}
