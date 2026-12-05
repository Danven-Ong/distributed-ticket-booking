package com.danven.systemtests;

import java.time.Duration;

/** Polling with a stated deadline; a miss names what was awaited. */
final class Waits {
    private Waits() {}

    interface Check {
        boolean done() throws Exception;
    }

    static void until(Duration timeout, String what, Check check) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.done()) {
                    return;
                }
                last = null;
            } catch (Exception failure) {
                last = failure;
            }
            Thread.sleep(200);
        }
        var miss = new AssertionError("Not reached within " + timeout + ": " + what);
        if (last != null) {
            miss.initCause(last);
        }
        throw miss;
    }

    /** @return elapsed time until the check passed */
    static Duration timed(Duration timeout, String what, Check check) throws Exception {
        long started = System.nanoTime();
        until(timeout, what, check);
        return Duration.ofNanos(System.nanoTime() - started);
    }
}
