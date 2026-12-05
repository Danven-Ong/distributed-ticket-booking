package com.danven.messaging;

import java.util.List;

/** The service's live processing paths, looked up by topic for records applied from the database. */
final class ReplayHandlers {
    private final List<QuarantineReplayHandler> handlers;

    ReplayHandlers(List<QuarantineReplayHandler> handlers) {
        this.handlers = List.copyOf(handlers);
    }

    /**
     * @param topic source topic of a stored record
     * @return the single handler consuming it
     * @throws UnsupportedTopicException none, or more than one, consumes the topic
     */
    QuarantineReplayHandler forTopic(String topic) {
        var matches = handlers.stream().filter(h -> h.supports(topic)).toList();
        if (matches.size() != 1) {
            throw new UnsupportedTopicException("No single replay handler for topic " + topic);
        }
        return matches.getFirst();
    }

    /** A stored record whose topic this service cannot process. */
    static final class UnsupportedTopicException extends RuntimeException {
        UnsupportedTopicException(String message) {
            super(message);
        }
    }
}
