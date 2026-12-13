package com.bank.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountEventConsumer {
    private final AccountService accountService;

    @KafkaListener(topicPattern = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String, Object> event
            ) {
       try {
           String receiverAccount = (String) event.get("receiverAccountNumber");
           BigDecimal amount = new BigDecimal(event.get("amount").toString());
            log.info("crediting account: {} with amount: {}", receiverAccount, amount);
           accountService.creditBalance(receiverAccount, amount);
       }
       catch (Exception e) {
           log.error("error crediting account: {}", e.getMessage());
       }

    }
@KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> event) {
        try {
            String accountNumber = (String) event.get("accountNumber");
            log.info("blocking account: {}", accountNumber);
            accountService.blockAccount(accountNumber);
        }
        catch (Exception e) {
            log.error("error blocking account: {}", e.getMessage());
        }
    }
}
