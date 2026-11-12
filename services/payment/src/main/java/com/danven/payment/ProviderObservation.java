package com.danven.payment;

import java.util.UUID;

/** Provider fact consumed by payment policy without depending on an HTTP adapter's nested DTO. */
public record ProviderObservation(UUID id, long amountMinor, String currency, String status) {}
