package com.bank.notification_service.notification;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@RequiredArgsConstructor
@Slf4j
@Service
public class NotificationService {


    @KafkaListener(topics = "transaction.otp.generated", groupId = "notification-service")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
        try {
            String otp = (String) payload.get("otp");
            String accountNumber = (String) payload.get("accountNumber");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");


            sendAlert(
                    accountNumber,
                    "Transaction Verification Required",
                    String.format(
                            "Suspicious activity detected on your account." +
                                    " Reason: %s. A transaction of %s is pending verification." +
                                    " Your OTP is %s and valid for 5 minutes. " +
                                    "If this wasn't you, ignore this message.",
                            reason,
                            amount,
                            otp
                    )
            );
        }
        catch (Exception e) {
            log.error("Error while processing OTP generated event: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.completed", groupId = "notification-service")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
        try {
            String senderAccountNumber = (String) payload.get("senderAccountNumber");
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();

            //debit alert notification to sender
            sendAlert(
                    senderAccountNumber,
                    "DEBIT ALERT",
                    String.format(
                            "%s debited from account %s. Transaction ID: %s",
                            amount,
                            senderAccountNumber,
                            transactionId
                    )
            );

            //credit alert notification to receiver
            sendAlert(
                    receiverAccountNumber,
                    "CREDIT ALERT",
                    String.format(
                            "%s credited to account %s. Transaction ID: %s",
                            amount,
                            receiverAccountNumber,
                            transactionId
                    )
            );
        }
        catch (Exception e) {
            log.error("Error sending transaction notification: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected", groupId = "notification-service")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(
                    accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format(
                            "A fraudulent transaction of %s with ID %s has been detected. Reason: %s"
                            + " Please contact your bank immediately.",
                            amount,
                            transactionId,
                            reason
                    )
            );
        }
        catch (Exception e) {
            log.error("Error sending fraud detected notification: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "account.refunded", groupId = "notification-service")
    public void consumeAccountRefunded(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String transactionId = (String) payload.get("transactionId");
            String amount = payload.get("amount").toString();
            String reason = (String) payload.get("reason");

            sendAlert(
                    accountNumber,
                    "ACCOUNT REFUND NOTIFICATION",
                    String.format(
                            "A refund of %s with transaction ID %s has been processed to your account."
                                    + " Reason: %s",
                            amount,
                            transactionId,
                            reason
                    )
            );
        }
        catch (Exception e) {
            log.error("Error sending account refunded notification: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.completed", groupId = "notification-service")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(
                    accountNumber,
                    "PAYMENT COMPLETED NOTIFICATION",
                    String.format(
                            "A payment of %s has been completed from your account."
                            + " reference: %s",
                            amount,
                            payload.get("reference")
                    )
            );
        }
        catch (Exception e) {
            log.error("Error sending payment completed notification: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed", groupId = "notification-service")
    public void consumePaymentFailed(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = payload.get("amount").toString();

            sendAlert(
                    accountNumber,
                    "PAYMENT FAILED NOTIFICATION",
                    String.format(
                            "A payment of %s has failed from your account."
                                    + " please try again or contact support",
                            amount
                    )
            );
        }
        catch (Exception e) {
            log.error("Error sending payment failed notification: {}", e.getMessage());
        }
    }

    private void sendAlert(String accountNumber, String subject, String message) {
        log.info("Sending alert to account {}: Subject: {}, Message: {}", accountNumber, subject, message);
    }
}

