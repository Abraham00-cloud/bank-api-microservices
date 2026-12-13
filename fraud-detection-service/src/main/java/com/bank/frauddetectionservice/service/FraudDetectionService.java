package com.bank.frauddetectionservice.service;

import com.bank.frauddetectionservice.client.AccountServiceClient;
import com.bank.frauddetectionservice.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;


    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;
    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionPerMinute;
    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        //fetch the real account balance from the account service
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);
        log.info("checking transaction: {} account: {} and balance: {}",
                transactionId, accountNumber, senderBalance);
        FraudCheckResult result = performFraudDetection(transactionId, accountNumber, amount, senderBalance);
        if (result.isSuspicious()) {
            log.warn("Suspicious activities detected in account {} for reason: {} requesting otp verification",
                    accountNumber, result.reason());
            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.reason());
            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);

        } else {
            log.info("Transaction {} is clean", transactionId);
            Map<String, Object>transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraudulent", false);
            transactionCleanEvent.put("reason", "Transaction is clean");
            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);
        }
    }

    private FraudCheckResult performFraudDetection(String transactionId, String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
        //velocity check: if the there are a lot of transactions in a short period of time, flag as suspicious
        if (isVelocityExceeded(accountNumber)) {
            
            return new FraudCheckResult(true, 
                    "Velocity limitExceeded: too many transactions in a short period of time(60 seconds)");
        }
        
        //amount check: if the transaction amount is greater than the average transaction amount, flag as suspicious
        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true, 
                    "Amount limitExceeded: transaction amount is greater than 3 times" +
                            " the average transaction amount");
            
        }
        
//        //balance check: if the transaction amount is greater than the account balance, flag as suspicious
//        if (isBalanceInsufficient(accountNumber, amount)) {
//            return new FraudCheckResult(true,
//                    "Balance insufficient: transaction amount is greater than the account balance");
//        }

        return new FraudCheckResult(false, "Transaction is clean");
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity:" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);
        if (count != null &&count == 1) {
            redisTemplate.expire(key, 60, TimeUnit.SECONDS);
        }
        log.info("velocity check for account: {} count: {}/{}", accountNumber, count, maxTransactionPerMinute);
        return count != null && count > maxTransactionPerMinute;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String averageKey = "fraud:average_amount:" + accountNumber;
        String averageString = redisTemplate.opsForValue().get(averageKey);
        if (averageString == null) {
            redisTemplate.opsForValue().set(averageKey, amount.toString());
            return false;
        }

        BigDecimal averageAmount = new BigDecimal(averageString);
        BigDecimal threshold = averageAmount.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));

        //update the average amount in redis
        BigDecimal newAverage = averageAmount.add(amount).divide(BigDecimal.valueOf(2));
        redisTemplate.opsForValue().set(averageKey, newAverage.toString());

        log.info("Amount check for account: {} amount: {} suspicious: {}", accountNumber, amount, amount.compareTo(threshold) > 0);
        return amount.compareTo(threshold) > 0;
    }

}
