package com.danven.reporting;

import com.danven.reporting.OccurrenceReports.OccurrenceReport;
import com.danven.reporting.OccurrenceReports.ReportList;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/** Token-protected occurrence reports ({@code REPORTING_READ_TOKEN}); read-only, never authorizes business work. */
@RestController
@RequestMapping("/api/v1/reports/occurrences")
class OccurrenceReportController {
    private final OccurrenceReportService reports;

    OccurrenceReportController(OccurrenceReportService reports) {
        this.reports = reports;
    }

    /**
     * @return every projected occurrence with booking counts and cash flow, unattributed payments, per-source
     *     freshness and the quarantine count
     */
    @GetMapping
    ReportList list() {
        return reports.list();
    }

    /**
     * @param id occurrence ID
     * @return 200 with the occurrence's totals; 404 problem with {@code freshness} and {@code diagnostics} when no
     *     projected checkout names it (Reporting has no catalog, so this does not claim the occurrence is unknown)
     */
    @GetMapping("/{id}")
    ResponseEntity<?> occurrence(@PathVariable UUID id) {
        OccurrenceReport report = reports.occurrence(id);
        if (report.occurrence() != null) {
            return ResponseEntity.ok(report);
        }
        var problem = ProblemDetail.forStatus(HttpStatus.NOT_FOUND);
        problem.setTitle("No projected checkout for this occurrence");
        problem.setProperty("freshness", report.freshness());
        problem.setProperty("diagnostics", report.diagnostics());
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(problem);
    }
}
