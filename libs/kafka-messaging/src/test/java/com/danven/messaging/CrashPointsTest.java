package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

class CrashPointsTest {
    final List<Integer> halts = new ArrayList<>();
    @TempDir Path dir;

    @AfterEach
    void disarm() {
        CrashPoints.configure(null, null, null, halts::add);
    }

    @Test
    void unsetIsInertForEveryPoint() {
        assertThat(CrashPoints.configure(" ", null, null, halts::add).point()).isEqualTo("none");
        assertThat(CrashPoints.armed()).isFalse();
        for (String name : CrashPoints.NAMES) {
            CrashPoints.reach(name, "payment.commands.v1", "m");
        }
        assertThat(halts).isEmpty();
    }

    @Test
    void haltsOnceAtTheArmedPointAndTopicThenStaysQuietAfterRestart() {
        Path marker = dir.resolve("crashed");
        CrashPoints.configure("relay.after-send", "payment.commands.v1", marker.toString(), halts::add);
        assertThat(CrashPoints.armed()).isTrue();

        CrashPoints.reach("outbox.after-commit", "payment.commands.v1", "m");
        CrashPoints.reach("relay.after-send", "inventory.commands.v1", "m");
        assertThat(halts).as("other points and topics pass").isEmpty();

        CrashPoints.reach("relay.after-send", "payment.commands.v1", "m");
        assertThat(halts).containsExactly(137);
        assertThat(Files.exists(marker)).isTrue();

        // The restarted process is configured identically; the marker keeps it running.
        CrashPoints.configure("relay.after-send", "payment.commands.v1", marker.toString(), halts::add);
        CrashPoints.reach("relay.after-send", "payment.commands.v1", "m");
        assertThat(halts).containsExactly(137);
    }

    @Test
    void anyTopicWhenNoneIsGiven() {
        CrashPoints.configure("receipt.after-commit", "", dir.resolve("m").toString(), halts::add);
        CrashPoints.reach("receipt.after-commit", "inventory.commands.v1", "m");
        assertThat(halts).containsExactly(137);
    }

    @Test
    void rejectsUnknownPointsAndMissingMarker() {
        assertThatThrownBy(() -> CrashPoints.configure("relay.before-send", null, "m", halts::add))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CrashPoints.configure("relay.after-send", null, " ", halts::add))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
