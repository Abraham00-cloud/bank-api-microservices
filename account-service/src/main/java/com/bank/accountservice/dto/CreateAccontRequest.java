package com.bank.accountservice.dto;

import com.bank.accountservice.entity.AccountType;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record CreateAccontRequest(
        @NotBlank(message = "Account holder name is required")
        String accountHolderName,

        @NotBlank(message = "email is required")
        @Email(message = "Invalid email format")
        String email,

        @NotBlank(message = "Phone number is required")
        String phoneNumber,

        @NotNull(message = "Initial deposit is required")
        @Positive(message = "Initial deposit must be positive")
        BigDecimal initialDeposit,

        @NotNull(message = "Account type is required")
        AccountType accountType


) {
}
