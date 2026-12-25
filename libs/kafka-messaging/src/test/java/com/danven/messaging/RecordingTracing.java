package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Test double for the library's own linking decisions: every span gets a fresh, valid {@code traceparent} that is
 * current while its work runs, and every span is recorded with the link it was given. The OpenTelemetry behaviour itself
 * is covered by {@link MessageTracingIT}.
 */
final class RecordingTracing implements MessageTracing {
    /** One started span. */
    record Started(String name, Kind kind, String link, String context) {}

    final List<Started> started = Collections.synchronizedList(new ArrayList<>());
    private final ThreadLocal<Deque<String>> current = ThreadLocal.withInitial(ArrayDeque::new);
    private final AtomicLong ids = new AtomicLong();

    @Override
    public String currentTraceparent() {
        return current.get().peek();
    }

    @Override
    public <T> T inLinkedSpan(String name, Kind kind, String link, Map<String, String> attributes, Supplier<T> work) {
        long id = ids.incrementAndGet();
        String context = "00-%032x-%016x-01".formatted(id, id);
        started.add(new Started(name, kind, link, context));
        current.get().push(context);
        try {
            return work.get();
        } finally {
            current.get().pop();
        }
    }

    Started only(String name) {
        var matching = started.stream().filter(s -> s.name().equals(name)).toList();
        if (matching.size() != 1) {
            throw new AssertionError("expected one span named " + name + " but got " + started);
        }
        return matching.getFirst();
    }
}
