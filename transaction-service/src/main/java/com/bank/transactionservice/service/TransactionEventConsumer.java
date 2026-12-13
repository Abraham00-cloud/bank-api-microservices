package com.bank.transactionservice.service;

import com.bank.transactionservice.entity.Transaction;
import com.bank.transactionservice.entity.TransactionStatus;
import com.bank.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@RequiredArgsConstructor
@Service
public class TransactionEventConsumer {
    private static final long OTP_EXPIRY_MINUTES = 5;
    private final TransactionRepository transactionRepository;
    private final TransactionService transactionService;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";


    //consume the verification required event from the kafka topic
    // and call the verifyOtp method in the TransactionService class
    @KafkaListener(topics = "verification.required", groupId = "transaction-service")
    public void consumeVerificationRequiredEvent( @Payload Map<String, Object> event) {
        try {
            String transactionId = (String) event.get("transactionId");
            String accountNumber = (String) event.get("accountNumber");
            String reason = (String) event.get("reason");
            log.info("verification required - transaction :{}", transactionId);

            Transaction transaction = transactionRepository
                    .findById(transactionId).orElseThrow(() -> new IllegalArgumentException("Transaction not found"));

            if (transaction.getStatus() != TransactionStatus.PROCESSING) {
                log.warn("Transaction : {} is not in PROCESSING status", transactionId);
                return;
            }

            String otp = String.format("%06d", (int) (Math.random() * 900000) + 100000);

            String otpKey = "verification:otp:" + transactionId;

            redisTemplate.opsForValue().set(otpKey, otp, OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);

            //update status from PROCESSING to PENDING_VERIFICATION
            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepository.save(transaction);
            log.info("OTP generated for transaction : {} and expires in :{} minutes",
                    transactionId, OTP_EXPIRY_MINUTES);

            //notify users: publish the otp event to the notification service to send the otp to the user
            Map<String, Object> otpEvent = Map.of(
                    "transactionId", transactionId,
                    "accountNumber", accountNumber,
                    "otp", otp,
                    "reason", reason,
                    "amount", event.get("amount")
            );
            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC, transactionId, otpEvent);

        } catch (Exception e) {
            log.error("Error processing verification required event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "fraud.check.clean", groupId = "transaction-service")
    public void consumeFraudCheckCleanResult(@Payload Map<String, Object> event) {
        try {
            String transactionId = (String) event.get("transactionId");
            transactionService.processCleanResult(transactionId);
        }
        catch (Exception e) {
            log.error("Error processing fraud check clean result: {}", e.getMessage(), e);
        }
    }
}
