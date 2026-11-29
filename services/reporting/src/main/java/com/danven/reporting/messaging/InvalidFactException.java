package com.danven.reporting.messaging;

import com.danven.messaging.InvalidMessageException;

/** A fact Reporting must quarantine: malformed content, or a conflict with the version already projected. */
public class InvalidFactException extends InvalidMessageException {
    /**
     * @param reason diagnostic stored with the quarantined bytes; never contains message content
     */
    public InvalidFactException(String reason) {
        super(reason);
    }
}
