package com.bank.accountservice.service;

import com.bank.accountservice.dto.CreateAccontRequest;
import com.bank.accountservice.dto.CreateAccountResponse;
import com.bank.accountservice.entity.Account;
import com.bank.accountservice.entity.AccountStatus;
import com.bank.accountservice.entity.AccountType;
import com.bank.accountservice.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Slf4j
@Service
@RequiredArgsConstructor
public class AccountService {
    private final AccountRepository accountRepository;
    private final SecureRandom secureRandom = new SecureRandom();
    private final int MAX_RETRIES = 5;
    private static final String BANK_PREFIX = "20";

    public CreateAccountResponse createAccount(CreateAccontRequest request) {
        if (accountRepository.existsByEmail(request.email())){
            throw new IllegalArgumentException("Account already exists");
        }
        Account account = new Account();
        account.setEmail(request.email());
        account.setBalance(BigDecimal.ZERO);
        account.setPhoneNumber(request.phoneNumber());
        account.setAccountHolderName(request.accountHolderName());
        account.setAccountType(request.accountType());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(request.initialDeposit());
        account.setDailyTransactionLimit(
                request.accountType() == AccountType.SAVINGS ?
                        new BigDecimal("100000") :
                        new BigDecimal("500000")
        );
        account.setAccountNumber(generateAccountNumber());
        accountRepository.save(account);
        return mapToCreateAccountResponse(account);
    }

    private String generateAccountNumber() {
        String accountNumber;
        int attempts = 0;
         do {
             if (attempts >= MAX_RETRIES) {
                 throw new RuntimeException("Failed to generate a unique account number after " + MAX_RETRIES + " attempts");
             }
             String initialAccountNumber = String.format("%08d", secureRandom.nextInt(100_000_000));
            accountNumber = BANK_PREFIX + initialAccountNumber;
            attempts++;
         }
         while(accountRepository.existsByAccountNumber(accountNumber));
         return accountNumber;
    }

    private CreateAccountResponse mapToCreateAccountResponse(Account account) {
        return new CreateAccountResponse(
                account.getId(),
                account.getAccountHolderName(),
                account.getAccountNumber(),
                account.getEmail(),
                account.getPhoneNumber(),
                account.getBalance(),
                account.getDailyTransactionLimit(),
                account.getAccountType(),
                account.getStatus(),
                account.getCreatedAt()
        );
    }

    public CreateAccountResponse getAccount(String accountNumber) {
            Account account = accountRepository.findByAccountNumber(accountNumber)
                    .orElseThrow(() -> new IllegalArgumentException("Account not found"));
            return mapToCreateAccountResponse(account);
    }

    public BigDecimal getBalance(String accountNumber) {
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));
        return account.getBalance();
    }

    public void blockAccount(String accountNumber) {
        log.info("Blocking account with account number: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account with account number: {} has been blocked", accountNumber);
    }

    public void deductAmount(String accountNumber, BigDecimal amount) {
        log.info("Deducting amount: {} from account number: {}", amount, accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new IllegalArgumentException("Account is not active");
        }
        if (account.getBalance().compareTo(amount) < 0) {
            throw new IllegalArgumentException("Insufficient balance");
        }
        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Amount: {} has been deducted from account number: {}", amount, accountNumber);
    }

    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("Crediting amount: {} to account number: {}", amount, accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new IllegalArgumentException("Account is not active");
        }
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Amount: {} has been credited to account number: {}", amount, accountNumber);
    }
}
