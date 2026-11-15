package com.danven.ticketbooking.booking;

import org.springframework.dao.TransientDataAccessException;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** A rolled-back lock/deadlock/statement timeout is distinct from an occupied-seat conflict. */
@RestControllerAdvice(assignableTypes = {HoldController.class, CheckoutController.class, BookingController.class})
class HoldErrors {
    /** Driver SQL-state fallback: this Spring/driver combination does not classify PostgreSQL 55P03. */
    @ExceptionHandler(UncategorizedSQLException.class)
    ResponseEntity<ProblemDetail> sql(UncategorizedSQLException error) {
        if (java.util.Set.of("55P03", "57014", "40P01", "40001").contains(error.getSQLException().getSQLState())) {
            return busy(error);
        }
        throw error;
    }

    @ExceptionHandler({TransientDataAccessException.class, TransactionTimedOutException.class})
    ResponseEntity<ProblemDetail> busy(RuntimeException error) {
        var problem =
                ProblemDetail.forStatusAndDetail(
                        org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE,
                        "Booking operation temporarily busy; retry with the same Idempotency-Key");
        return ResponseEntity.status(503).header("Retry-After", "1").header("Cache-Control", "no-store").body(problem);
    }
}
