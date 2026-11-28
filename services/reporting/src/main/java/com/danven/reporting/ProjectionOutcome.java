package com.danven.reporting;

/** How a valid fact affected its projection row. Conflicts are not outcomes: they are quarantined. */
public enum ProjectionOutcome {
    /** Inserted, or advanced the row to a higher version. */
    APPLIED,
    /** Exact bytes of the version already stored. */
    DUPLICATE,
    /** Lower version than the one stored; a newer complete state already applies. */
    STALE
}
