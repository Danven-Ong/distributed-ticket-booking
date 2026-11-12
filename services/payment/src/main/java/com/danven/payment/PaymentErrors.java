package com.danven.payment;

import org.springframework.dao.TransientDataAccessException;
import org.springframework.http.*;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.bind.annotation.*;

/** Definitive deadline rejection is distinct from transport uncertainty or retryable database failure. */
@RestControllerAdvice
class PaymentErrors {
    @ExceptionHandler(PaymentService.DeadlineExpired.class)
    ResponseEntity<ProblemDetail> expired() {
        var problem =
                ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "New attempt was not accepted before deadline");
        problem.setProperty("code", "DEADLINE_EXPIRED");
        return ResponseEntity.status(409).body(problem);
    }

    @ExceptionHandler(UncategorizedSQLException.class)
    ResponseEntity<ProblemDetail> sql(UncategorizedSQLException error) {
        if (java.util.Set.of("55P03", "57014", "40P01", "40001").contains(error.getSQLException().getSQLState())) {
            return busy();
        }
        throw error;
    }

    @ExceptionHandler({TransientDataAccessException.class, TransactionTimedOutException.class})
    ResponseEntity<ProblemDetail> busy() {
        return ResponseEntity.status(503)
                .header("Retry-After", "1")
                .body(ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Retry the same command"));
    }
}
