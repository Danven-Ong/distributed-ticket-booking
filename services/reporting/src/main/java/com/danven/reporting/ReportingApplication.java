package com.danven.reporting;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Independently runnable Reporting service. It consumes Booking and Payment facts into its own database and never
 * authorizes inventory or financial work.
 */
@SpringBootApplication
@EnableScheduling
public class ReportingApplication {
    public static void main(String[] args) {
        SpringApplication.run(ReportingApplication.class, args);
    }
}
