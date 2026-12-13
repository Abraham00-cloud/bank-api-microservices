package com.bank.transactionservice.dto;

import com.bank.transactionservice.entity.TransactionType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record TransferRequest(
        @NotBlank(message = "Sender account number is required")
    String senderAccountNumber,
    @NotBlank(message = "Receiver account number is required")
    String receiverAccountNumber,
    @NotNull(message = "Amount is required") @Positive(message = "Amount must be greater than zero")
    BigDecimal amount,
    String description
) {
}
