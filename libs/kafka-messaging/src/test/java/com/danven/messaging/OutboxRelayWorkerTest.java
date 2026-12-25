package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.*;

import com.danven.messaging.config.MessagingAutoConfiguration;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Publication uncertainty, bounded claims and orderly stop; no broker is replaced in integration acceptance. */
@SuppressWarnings("unchecked")
class OutboxRelayWorkerTest {
    final OutboxStore messages = mock(OutboxStore.class);

    @SuppressWarnings("unchecked")
    final KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);

    final OutboxDelivery work =
            new OutboxDelivery(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    "fixture",
                    "{ \"messageId\": \"retained\" }",
                    UUID.randomUUID());

    @Test
    void failedSendNeverAcknowledgesOrClaimsSuccessorAndKeepsOriginalBytes() {
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("outcome unknown")));
        var relay = new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(250));
        relay.relay();
        var sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(publisher).send(sent.capture());
        assertThat(sent.getValue().topic()).isEqualTo(work.topic());
        assertThat(sent.getValue().key()).isEqualTo(work.aggregate().toString());
        assertThat((byte[]) sent.getValue().value()).isEqualTo(work.body().getBytes(StandardCharsets.UTF_8));
        assertThat(sent.getValue().headers().toArray()).as("no trace context, no header").isEmpty();
        verify(messages).failed(work);
        verify(messages, never()).published(any());
        verify(messages, times(1)).claim();
    }

    @Test
    void successfulDrainClaimsIndividuallyAndStopsAtFiniteRecordLimit() {
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        new OutboxRelayWorker(messages, publisher, 3, Duration.ofMillis(250)).relay();
        var order = inOrder(messages, publisher);
        for (int i = 0; i < 3; i++) {
            order.verify(messages).claim();
            order.verify(publisher).send(any(ProducerRecord.class));
            order.verify(messages).published(work);
        }
        order.verifyNoMoreInteractions();
    }

    @Test
    void shutdownWaitsForBoundedSendAndPreventsAnotherClaim() throws Exception {
        var result = new CompletableFuture<SendResult<String, byte[]>>();
        var sending = new CountDownLatch(1);
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenAnswer(
                        call -> {
                            sending.countDown();
                            return result;
                        });
        var relay = new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(250));
        try (var threads = Executors.newFixedThreadPool(2)) {
            var draining = threads.submit(relay::relay);
            assertThat(sending.await(2, TimeUnit.SECONDS)).isTrue();
            var closing = threads.submit(relay::close);
            try {
                assertThatThrownBy(() -> closing.get(100, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            } finally {
                result.complete(null);
            }
            draining.get(2, TimeUnit.SECONDS);
            closing.get(2, TimeUnit.SECONDS);
            relay.relay();
            verify(messages, times(1)).claim();
            verify(messages).published(work);
        }
    }

    @Test
    void slowSendStopsDrainBeforeClaimingMoreWork() {
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenAnswer(
                        call -> {
                            Thread.sleep(20);
                            return CompletableFuture.completedFuture(null);
                        });
        new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(1)).relay();
        verify(messages, times(1)).claim();
        verify(messages).published(work);
    }

    @Test
    void backlogLargerThanOneBatchIsSentWithoutResting() {
        var waiting = new AtomicInteger(40);
        when(messages.claim()).thenAnswer(call -> waiting.getAndDecrement() > 0 ? work : null);
        when(publisher.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(250)).drain();
        verify(publisher, times(40)).send(any(ProducerRecord.class));
        verify(messages, times(41)).claim();
    }

    @Test
    void backlogIsSentWithoutRestingWhenTheTimeBudgetEndsEachBatch() {
        var waiting = new AtomicInteger(5);
        when(messages.claim()).thenAnswer(call -> waiting.getAndDecrement() > 0 ? work : null);
        when(publisher.send(any(ProducerRecord.class)))
                .thenAnswer(
                        call -> {
                            Thread.sleep(5);
                            return CompletableFuture.completedFuture(null);
                        });
        new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(1)).drain();
        verify(publisher, times(5)).send(any(ProducerRecord.class));
    }

    @Test
    void failuresRestInsteadOfRetryingAtOnce() {
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")));
        var relay = new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(250));
        assertTimeoutPreemptively(Duration.ofSeconds(5), relay::drain);
        verify(messages, times(1)).claim();

        reset(messages);
        when(messages.claim()).thenThrow(new IllegalStateException("database down"));
        assertTimeoutPreemptively(Duration.ofSeconds(5), relay::drain);
        verify(messages, times(1)).claim();
    }

    @Test
    void idleRelayRestsBetweenChecks() throws Exception {
        try (var ignored = scheduledRelay()) {
            Thread.sleep(1000);
            // About five checks at the 200 ms default; a busy loop makes thousands.
            verify(messages, atMost(8)).claim();
            verify(messages, atLeast(2)).claim();
        }
    }

    @Test
    void shutdownDuringABacklogDoesNotWaitForTheBacklog() {
        when(messages.claim()).thenReturn(work);
        when(publisher.send(any(ProducerRecord.class)))
                .thenAnswer(
                        call -> {
                            Thread.sleep(2);
                            return CompletableFuture.completedFuture(null);
                        });
        var context = scheduledRelay();
        verify(messages, timeout(5000).atLeast(40)).claim();
        long began = System.nanoTime();
        context.close();
        assertThat(Duration.ofNanos(System.nanoTime() - began)).isLessThan(Duration.ofSeconds(5));
        var claims = mockingDetails(messages).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("claim"))
                .count();
        verify(messages, times((int) claims)).published(work);
    }

    /** The relay on the same scheduler settings as {@link MessagingAutoConfiguration}. */
    private AnnotationConfigApplicationContext scheduledRelay() {
        var context = new AnnotationConfigApplicationContext();
        context.register(Scheduling.class);
        context.registerBean(
                "outboxRelayScheduler",
                ThreadPoolTaskScheduler.class,
                () -> new MessagingAutoConfiguration(context.getEnvironment()).outboxRelayScheduler());
        context.registerBean(
                OutboxRelayWorker.class,
                () -> new OutboxRelayWorker(messages, publisher, 16, Duration.ofMillis(250)));
        context.refresh();
        return context;
    }

    @EnableScheduling
    static class Scheduling {}
}
