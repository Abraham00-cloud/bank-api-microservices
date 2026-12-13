package com.bank.accountservice.dto;

import com.bank.accountservice.entity.AccountStatus;
import com.bank.accountservice.entity.AccountType;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record CreateAccountResponse(

    String id,
    String accountHolderName,
    String accountNumber,
    String email,
    String phoneNumber,
    BigDecimal balance,
    BigDecimal dailyTransactionLimit,
    AccountType accountType,
    AccountStatus status,
    LocalDateTime createdAt
) {
}
