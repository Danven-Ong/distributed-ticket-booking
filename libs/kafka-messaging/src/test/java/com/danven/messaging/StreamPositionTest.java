package com.danven.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class StreamPositionTest {
    @Test
    void onlySequencesAboveTheLegacyBoundaryAndWithinTheWatermarkMayHaveLostTheirReceipt() {
        var position = new StreamPosition(20, 15, 10);

        assertThat(position.mayHavePrunedReceipt(10)).as("legacy receipts are never pruned").isFalse();
        assertThat(position.mayHavePrunedReceipt(11)).isTrue();
        assertThat(position.mayHavePrunedReceipt(15)).isTrue();
        assertThat(position.mayHavePrunedReceipt(16)).as("receipt still retained").isFalse();
    }
}
