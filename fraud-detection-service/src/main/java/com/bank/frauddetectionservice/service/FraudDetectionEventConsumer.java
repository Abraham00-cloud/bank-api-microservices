package com.bank.frauddetectionservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionEventConsumer {

    private final FraudDetectionService fraudDetectionService;


    //listen to the transaction.initiated topic and process the transaction for fraud detection
    //every transaction must go through this fraud detection process before proceeding to the next phase
    @KafkaListener(topics = "transaction.initiated", groupId = "fraud-detection-group")
    public void consumeTransactionInitiated(
            @Payload Map<String, Object> payload
    ) {
        log.info("Received transaction for fraud detection: {}", payload.get("transactionId"));
        try {
            fraudDetectionService.checkTransaction(payload);
        }
        catch (Exception e) {
            log.error("Error processing transaction for fraud detection: {}", e.getMessage());
        }
    }

}
