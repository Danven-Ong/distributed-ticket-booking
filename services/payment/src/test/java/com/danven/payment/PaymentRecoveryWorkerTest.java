package com.danven.payment;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.payment.integrations.provider.ProviderClient;

import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** When workers rest: an empty table or a failing database must never be polled in a tight loop. */
class PaymentRecoveryWorkerTest {
    private final PaymentService payments = mock(PaymentService.class);

    @Test
    void restsBetweenChecksWhenNothingIsDue() throws Exception {
        var checks = new AtomicInteger();
        when(payments.claim()).thenAnswer(call -> {
            checks.incrementAndGet();
            return List.of();
        });
        assertRested(checks);
    }

    @Test
    void restsAfterADatabaseError() throws Exception {
        var checks = new AtomicInteger();
        when(payments.claim()).thenAnswer(call -> {
            checks.incrementAndGet();
            throw new TransientDataAccessResourceException("database down");
        });
        assertRested(checks);
    }

    @Test
    void rejectsSettingsThatCannotWork() {
        assertThatIllegalArgumentException().isThrownBy(() -> worker(0, 500));
        assertThatIllegalArgumentException().isThrownBy(() -> worker(51, 500));
        assertThatIllegalArgumentException().isThrownBy(() -> worker(5, 0));
    }

    /** Two workers checking every 100 ms for a second make about 20 checks, however fast each check returns. */
    private void assertRested(AtomicInteger checks) throws Exception {
        var worker = worker(2, 100);
        worker.start();
        Thread.sleep(1000);
        worker.stop();
        assertThat(checks.get()).isBetween(4, 24);
    }

    private PaymentRecoveryWorker worker(int workers, long pollDelayMs) {
        return new PaymentRecoveryWorker(payments, mock(ProviderClient.class), tracing(), workers, pollDelayMs);
    }

    private static MessageTracing tracing() {
        var tracing = mock(MessageTracing.class);
        when(tracing.workerRun(any())).thenReturn(MessageTracing.WorkerRun.NONE);
        return tracing;
    }
}
