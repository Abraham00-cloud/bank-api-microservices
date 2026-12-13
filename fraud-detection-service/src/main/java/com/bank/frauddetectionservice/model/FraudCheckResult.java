package com.bank.frauddetectionservice.model;

public record FraudCheckResult(
        boolean isSuspicious,
        String reason
) {
}
