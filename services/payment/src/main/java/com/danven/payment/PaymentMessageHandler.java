package com.danven.payment;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import com.danven.payment.messaging.MessageHandler;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

/**
 * Adapts Booking's Kafka commands to PaymentService decisions. Runs inside the receipt transaction: the receipt,
 * durable operation outcome (acceptance or rejection) and result outbox commit together. A business rejection rolls
 * back only the decision's provisional writes (a savepoint), never the receipt; infrastructure failures propagate
 * so the record is retried.
 */
@Component
@ConditionalOnProperty(name = "payment.messaging.enabled", havingValue = "true")
class PaymentMessageHandler implements MessageHandler {
    /** Integration principal for Booking; Kafka topic ACLs, not message content, establish this trust. */
    static final String CLIENT = "booking";

    private final PaymentService payments;
    private final PaymentRepository repository;
    private final PaymentResultOutbox results;
    private final TransactionTemplate savepoint;

    PaymentMessageHandler(
            PaymentService payments,
            PaymentRepository repository,
            PaymentResultOutbox results,
            TransactionTemplate transactions) {
        this.payments = payments;
        this.repository = repository;
        this.results = results;
        this.savepoint = new TransactionTemplate(transactions.getTransactionManager());
        this.savepoint.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
    }

    /**
     * @param message authenticated envelope after receipt and sequence checks
     * @throws Invalid malformed payload, conflicting reuse of an operation ID, or a cross-checkout status query
     */
    @Override
    public void apply(Message message) {
        validate(message);
        repository.lockOperation(message.operationId());
        switch (message.type()) {
            case "RequestPayment" -> requestPayment(message);
            case "RequestRefund" -> requestRefund(message);
            default -> status(message);
        }
    }

    private void requestPayment(Message m) {
        var p = m.payload().purchase();
        var input =
                new PaymentService.AttemptInput(p.amountMinor(), p.currency(), p.holdDeadline(), p.previousPaymentId());
        String binding = PaymentService.paymentBinding(m.aggregateId(), input);
        decide(
                m,
                "RequestPayment",
                binding,
                () -> payments.decidePayment(CLIENT, m.aggregateId(), m.operationId().toString(), input));
    }

    private void requestRefund(Message m) {
        UUID payment = m.payload().paymentId();
        String binding = PaymentService.refundBinding(m.aggregateId(), payment);
        decide(
                m,
                "RequestRefund",
                binding,
                () -> payments.decideRefund(CLIENT, payment, m.aggregateId(), m.operationId().toString()));
    }

    private void decide(
            Message m, String kind, String binding, java.util.function.Supplier<PaymentService.Decision> decision) {
        var saved = repository.operation(m.operationId());
        if (saved.isPresent()) {
            var o = saved.get();
            if (!o.client().equals(CLIENT) || !o.kind().equals(kind) || !o.binding().equals(binding)) {
                throw new Invalid("Operation binding conflict");
            }
            reply(m, o);
            return;
        }
        var result =
                savepoint.execute(
                        status -> {
                            var d = decision.get();
                            if (d instanceof PaymentService.Rejected) {
                                status.setRollbackOnly();
                            }
                            return d;
                        });
        var outcome =
                switch (result) {
                    case PaymentService.Accepted a ->
                            new PaymentRepository.Operation(
                                    CLIENT,
                                    m.aggregateId(),
                                    kind,
                                    binding,
                                    "ACCEPTED",
                                    null,
                                    a.payment().paymentId());
                    case PaymentService.Rejected r when r.reason().equals("COMMAND_BINDING_CHANGED") ->
                            throw new Invalid("Operation binding conflict");
                    case PaymentService.Rejected r ->
                            new PaymentRepository.Operation(
                                    CLIENT, m.aggregateId(), kind, binding, "REJECTED", r.reason(), null);
                };
        repository.saveOperation(m.operationId(), outcome);
        reply(m, outcome);
    }

    private void reply(Message m, PaymentRepository.Operation o) {
        String subject = o.kind().equals("RequestPayment") ? "Payment" : "Refund";
        String type = subject + (o.outcome().equals("ACCEPTED") ? "Accepted" : "Rejected");
        results.reply(m, type, m.operationId(), null, null, o.outcome(), o.reason(), o.payment());
    }

    /** Read-only: an unknown target creates no checkout, attempt, command or operation outcome. */
    private void status(Message m) {
        UUID target = m.payload().targetOperationId();
        var saved = repository.operation(target);
        if (saved.isPresent()) {
            var o = saved.get();
            if (!o.client().equals(CLIENT) || !o.checkout().equals(m.aggregateId())) {
                throw new Invalid("Status query checkout mismatch");
            }
            results.reply(
                    m,
                    "PaymentOperationStatus",
                    m.operationId(),
                    target,
                    o.kind(),
                    o.outcome(),
                    o.reason(),
                    o.payment());
            return;
        }
        var command = repository.acceptedCommand(CLIENT, target.toString());
        if (command.isPresent()) {
            UUID payment = command.get().payment();
            var view = repository.find(CLIENT, payment).orElseThrow();
            if (!view.checkoutId().equals(m.aggregateId())) {
                throw new Invalid("Status query checkout mismatch");
            }
            String kind = command.get().binding().equals("ATTEMPT") ? "RequestPayment" : "RequestRefund";
            results.reply(m, "PaymentOperationStatus", m.operationId(), target, kind, "ACCEPTED", null, payment);
            return;
        }
        results.reply(
                m, "PaymentOperationStatus", m.operationId(), target, null, "UNKNOWN", "OPERATION_UNKNOWN", null);
    }

    /**
     * Payload rules per command type; every consumed field is required or must be absent.
     *
     * @param m envelope already validated by MessagingService
     * @throws Invalid malformed or misrouted payload
     */
    static void validate(Message m) {
        var p = m.payload();
        if (p.checkoutId() == null || !p.checkoutId().equals(m.aggregateId())) {
            throw new Invalid("Payment routing mismatch");
        }
        if (p.operationType() != null
                || p.outcome() != null
                || p.reason() != null
                || p.payment() != null
                || p.decidedAt() != null) {
            throw new Invalid("Result fields are not allowed in a command");
        }
        switch (m.type()) {
            case "RequestPayment" -> {
                var purchase = p.purchase();
                if (purchase == null
                        || purchase.amountMinor() == null
                        || purchase.amountMinor() < 0
                        || !"SGD".equals(purchase.currency())
                        || purchase.holdDeadline() == null) {
                    throw new Invalid("Invalid purchase binding");
                }
                if (p.paymentId() != null || p.targetOperationId() != null) {
                    throw new Invalid("Unexpected field in RequestPayment");
                }
            }
            case "RequestRefund" -> {
                if (p.paymentId() == null) {
                    throw new Invalid("Missing refund payment");
                }
                if (p.purchase() != null || p.targetOperationId() != null) {
                    throw new Invalid("Unexpected field in RequestRefund");
                }
            }
            case "GetPaymentOperationStatus" -> {
                if (p.targetOperationId() == null) {
                    throw new Invalid("Missing target operation");
                }
                if (p.purchase() != null || p.paymentId() != null) {
                    throw new Invalid("Unexpected field in GetPaymentOperationStatus");
                }
            }
            default -> throw new Invalid("Unsupported payment command");
        }
    }
}
