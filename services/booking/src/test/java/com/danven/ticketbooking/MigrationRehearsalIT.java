package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;

/** Executes the actual rehearsal SQL against historical cancellation/resale and unresolved financial fixtures. */
@SpringBootTest(properties = {"payment.worker.enabled=false", "messaging.enabled=false"})
@Import(TestcontainersConfiguration.class)
class MigrationRehearsalIT {
    @Autowired JdbcTemplate db;
    @Autowired TransactionTemplate tx;
    @Autowired ObjectMapper json;

    private String fixture(String name) throws Exception {
        return Files.readString(
                ServiceProcesses.repositoryRoot()
                        .resolve("services/booking/src/test/resources/migration/" + name + ".json"));
    }

    private void run(String booking, String payment, Runnable assertions) throws Exception {
        String sql = Files.readString(ServiceProcesses.repositoryRoot().resolve("scripts/m4-cutover/rehearse.sql"));
        tx.executeWithoutResult(
                status -> {
                    status.setRollbackOnly();
                    db.execute(
                            "CREATE SCHEMA rehearsal; CREATE TABLE rehearsal.source(kind TEXT PRIMARY KEY,document JSONB NOT NULL)");
                    db.update(
                            "INSERT INTO rehearsal.source VALUES ('booking',?::jsonb),('payment',?::jsonb)",
                            booking,
                            payment);
                    db.execute(sql);
                    assertions.run();
                });
    }

    @Test
    void preservesHistoryReplacementOwnershipKeysPricesAndUnresolvedFinancialIdentities() throws Exception {
        run(
                fixture("booking"),
                fixture("payment"),
                () -> {
                    assertThat(
                                    db.queryForObject(
                                            "SELECT count(*) FROM rehearsal.booking_history WHERE body->>'seat_id'='00000000-0000-0000-0000-000000000011'",
                                            Integer.class))
                            .isEqualTo(2);
                    assertThat(
                                    db.queryForObject(
                                            "SELECT body->>'booking_id' FROM rehearsal.allocation WHERE body->>'seat_id'='00000000-0000-0000-0000-000000000011'",
                                            String.class))
                            .endsWith("062");
                    assertThat(
                                    db.queryForObject(
                                            "SELECT count(*) FROM rehearsal.financial_history WHERE relation='payment.attempt' AND body->>'status'='PENDING'",
                                            Integer.class))
                            .isEqualTo(1);
                    assertThat(db.queryForObject("SELECT count(*) FROM rehearsal.hold", Integer.class)).isEqualTo(4);
                    assertThat(
                                    db.queryForObject(
                                            "SELECT count(*) FROM rehearsal.purchase_history WHERE body->>'price_minor'='10000'",
                                            Integer.class))
                            .isEqualTo(3);
                    assertThat(
                                    db.queryForObject(
                                            "SELECT count(*) FROM rehearsal.purchase_history WHERE body->>'generation'='8'",
                                            Integer.class))
                            .isEqualTo(1);
                    assertThat(
                                    db.queryForObject(
                                            "SELECT count(*) FROM rehearsal.record WHERE body->>'request_key'='cancel-key'",
                                            Integer.class))
                            .isEqualTo(1);
                });
    }

    @Test
    void rejectsFinancialBindingChangeAndCancelledAllocationResurrection() throws Exception {
        String booking = fixture("booking"), payment = fixture("payment");
        assertThatThrownBy(
                        () ->
                                run(
                                        booking,
                                        payment.replace("\"amount_minor\": 10000", "\"amount_minor\": 9999"),
                                        () -> {}))
                .hasMessageContaining("Financial purchase binding mismatch");
        var tree = json.readTree(booking);
        ((tools.jackson.databind.node.ObjectNode) tree.get("tables").get("booking.seat_inventory").get(0))
                .put("booking_id", "00000000-0000-0000-0000-000000000061");
        assertThatThrownBy(() -> run(json.writeValueAsString(tree), payment, () -> {}))
                .hasMessageContaining("Invalid current booking pointer");
    }

    @Test
    void rejectsMissingSourceTableAndChangedSavedPrice() throws Exception {
        var tree = json.readTree(fixture("booking"));
        ((tools.jackson.databind.node.ObjectNode) tree.get("tables")).remove("booking.checkout_request");
        assertThatThrownBy(() -> run(json.writeValueAsString(tree), fixture("payment"), () -> {}))
                .hasMessageContaining("Required source tables missing");
        assertThatThrownBy(
                        () ->
                                run(
                                        fixture("booking").replace("\"price_minor\": 10000", "\"price_minor\": 9999"),
                                        fixture("payment"),
                                        () -> {}))
                .hasMessageContaining("Purchase price snapshot mismatch");
    }
}
