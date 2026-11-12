package com.danven.payment;

/** Financial operation selected for recovery; application code revalidates it when applying provider observations. */
public record PaymentWork(String client, PaymentView payment) {}
