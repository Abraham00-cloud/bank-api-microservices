package com.bank.paymentservice.dto;

import java.math.BigDecimal;

public record PaymentOrderDto(
        String paymentId,
        String reference,
        String authorizationUrl,
        BigDecimal amount,
        String accessCode,
        String accountNumber,
        String currency,
        String status,
        String publicKey
) {
}
