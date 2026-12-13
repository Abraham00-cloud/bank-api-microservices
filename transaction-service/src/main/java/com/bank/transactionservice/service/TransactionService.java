package com.bank.transactionservice.service;

import com.bank.transactionservice.client.AccountServiceClient;
import com.bank.transactionservice.client.event.TransactionInitiatedEvent;
import com.bank.transactionservice.dto.TransactionResponse;
import com.bank.transactionservice.dto.TransferRequest;
import com.bank.transactionservice.entity.Transaction;
import com.bank.transactionservice.entity.TransactionStatus;
import com.bank.transactionservice.entity.TransactionType;
import com.bank.transactionservice.event.TransactionCompletedEvent;
import com.bank.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.lang.reflect.AccessFlag;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    public TransactionResponse transfer(TransferRequest request) {
        //first step is to deduct the amount from the sender's account (Saga step 1)
        log.info("Processing transfer request: {}", request);
        accountServiceClient.deductAmount(request.senderAccountNumber(), request.amount());

        //after deducting the amount, we create a transaction record with status PROCESSING
        Transaction transaction = new Transaction();
        transaction.setAmount(request.amount());
        transaction.setSenderAccountNumber(request.senderAccountNumber());
        transaction.setReceiverAccountNumber(request.receiverAccountNumber());
        transaction.setDescription(request.description());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setReferenceId(UUID.randomUUID().toString());
        Transaction savedTransaction = transactionRepository.save(transaction);
        log.info("Transaction saved as processing: {}", savedTransaction.getId());


        //send a transaction initiated event to (Kafka SAGA step 2) / publish for fraud (check) detection and notification service to consume
        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, transaction.getId(), event);
        log.info("Transaction initiated event sent to Kafka for transaction: {}", savedTransaction.getId());


       return mapToResponse(savedTransaction);
    }

    private TransactionResponse mapToResponse(Transaction transaction) {
        return new TransactionResponse(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getType(),
                transaction.getStatus(),
                transaction.getDescription(),
                transaction.getFailureReason(),
                transaction.getReferenceId(),
                transaction.getCreatedAt()
        );
    }

    public TransactionResponse getTransaction(String transactionId) {
        Transaction transaction = transactionRepository
                .findById(transactionId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Transaction not found"));
        return mapToResponse(transaction);
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository.
                findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    public TransactionResponse verifyOtp(String transactionId, String otp) {
        log.info("Verifying OTP for transaction: {}", transactionId);
        Transaction transaction = transactionRepository
                .findById(transactionId)
                .orElseThrow(() -> new IllegalArgumentException("Transaction not found"));

        if (transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new IllegalStateException("Transaction is not pending verification");
        }

        //verify the otp with the one stored in redis
        String otpKey = "verification:otp:" + transactionId;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null ) {
            log.info("OTP expired for transaction: {}", transactionId);
            compensateTransaction(transaction, "OTP expired - Transaction cancelled and amount refunded");
            return mapToResponse(transaction);
        }

        if (!storedOtp.equals(otp)) {
            //block accont and refund
            log.info("Invalid OTP for transaction: {} refunding and blocking account", transactionId);
            compensateTransactionAndBlockAccount(transaction, "Invalid OTP - Transaction cancelled, account blocked and amount refunded");
            return mapToResponse(transaction);
        }

        log.info("OTP verified for transaction: {}, completeing transaction", transactionId);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        
        return mapToResponse(transaction);
    }

    private void completeTransaction(Transaction transaction) {
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        //publish transaction completed event to kafka for account service to consume
        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);
        log.info("SAGA completed - Transaction completed event sent to Kafka for transaction: {}", transaction.getId());

    }

    private void compensateTransactionAndBlockAccount(Transaction transaction, String reason) {
        //publish fraud.detected event to kafka for account service to consume and block the account
        Map<String, Object> fraudDetectedEvent = Map.of(
                "transactionId", transaction.getId(),
                "senderAccountNumber", transaction.getSenderAccountNumber(),
                "receiverAccountNumber", transaction.getReceiverAccountNumber(),
                "amount", transaction.getAmount(),
                "reason", reason
        );
        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getId(), fraudDetectedEvent);
        log.info("Fraud detected event sent to Kafka for transaction: {}, " +
                "and account will be blocked, kindly contact your bank", transaction.getId());
        compensateTransaction(transaction, reason);

    }

    private void compensateTransaction(Transaction transaction, String reasson) {
        log. info("Account compensation - returning amount :{} to sender account :{}", transaction.getAmount(), transaction.getSenderAccountNumber());
        accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());
        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reasson + "compensation completed and refunded to sender account at: " + LocalDateTime.now());
        transactionRepository.save(transaction);

        //publish transaction refunded event to kafka for notification service to consume
        Map<String, Object> refundedEvent = Map.of(
                "transactionId", transaction.getId(),
                "senderAccountNumber", transaction.getSenderAccountNumber(),
                "receiverAccountNumber", transaction.getReceiverAccountNumber(),
                "amount", transaction.getAmount(),
                "reason", reasson
        );
        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), transaction);

        log.info("Transaction refunded event sent to Kafka for transaction: {}", transaction.getId());
    }

    public void processCleanResult(String transactionId) {
        log.info("Processing fraud check clean result for transaction: {}", transactionId);
        Transaction transaction = transactionRepository
                .findById(transactionId)
                .orElseThrow(() -> new IllegalArgumentException("Transaction not found"));
        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            log.warn("Transaction : {} is not in PROCESSING status", transactionId);
            return;
        }
        completeTransaction(transaction);
    }
}
