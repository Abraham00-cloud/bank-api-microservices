package com.bank.transactionservice.dto;

import com.bank.transactionservice.entity.TransactionStatus;
import com.bank.transactionservice.entity.TransactionType;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record TransactionResponse(
    String id,
    String senderAccountNumber,
    String receiverAccountNumber,
    BigDecimal amount,
    TransactionType type,
    TransactionStatus status,
    String description,
    String failureReason,
    String referenceId,
    LocalDateTime createdAt
) {
}
