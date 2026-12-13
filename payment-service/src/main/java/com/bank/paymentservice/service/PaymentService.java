package com.bank.paymentservice.service;


import com.bank.paymentservice.dto.CreatePaymentRequest;
import com.bank.paymentservice.dto.PaymentOrderDto;
import com.bank.paymentservice.entity.Payment;
import com.bank.paymentservice.entity.PaymentStatus;
import com.bank.paymentservice.repository.PaymentRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${paystack.secret-key}")
    private String secretKey;

    @Value("${paystack.default.currency:NGN}")
    private String defaultCurrency;

    @Value("${paystack.callback-url}")
    private String callbackUrl;

    @Value("${paystack.base-url}")
    private String baseUrl;

    @Value("${paystack.public-key}")
    private String publicKey;

    private static final String PAYMENT_SUCCESSFUL_TOPIC = "payment_successful";
    private static final String PAYMENT_FAILED_TOPIC = "payment_failed";


    @Transactional
    public PaymentOrderDto createPaymentOrder(CreatePaymentRequest request) {

        String currency = (request.currency() == null || request.currency().isBlank())
                ? defaultCurrency : request.currency();
        long amountInSubunits = request.amount()
                .multiply(new BigDecimal(100))
                .setScale(0, BigDecimal.ROUND_HALF_UP)
                .longValueExact();

        String reference = "Pay_" + System.currentTimeMillis()
                + UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 8)
                .toUpperCase();

        Map<String, Object> body = new HashMap<>();
        body.put("amount", amountInSubunits);
        body.put("email", request.email());
        body.put("currency", currency);
        body.put("reference", reference);
        if (callbackUrl != null && !callbackUrl.isBlank()) {
            body.put("callback_url", callbackUrl);
        }
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("accountNumber", request.accountNumber());
        if (request.description() != null && !request.description().isBlank()) {
            metadata.put("description", request.description());
        }
        body.put("metadata", metadata);

        log.info("Initializing Paystack transaction for account {} amount {} {} ref {}",
                request.accountNumber(), request.amount(), currency, reference);

        RestClient restClient = RestClient.builder()
                .baseUrl(baseUrl)
                .defaultHeader(HttpHeaders.AUTHORIZATION,"Bearer " + secretKey)
                .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .build();

        Map<String, Object> responseBody = restClient.post()
                .uri("/transaction/initialize")
                .body(body)
                .retrieve()
                .body(Map.class);

        if (responseBody == null || !Boolean.TRUE.equals(responseBody.get("status"))) {
            String message = responseBody != null ? String.valueOf(responseBody.get("message")) : "Empty Paystack response";
            throw new RuntimeException("Paystack initialization failed: " + message);
        }

        Map<String, Object> data = (Map<String, Object>) responseBody.get("data");
        String authorizationUrl = data != null ? (String) data.get("authorization_url") : null;
        String accessCode = data != null ? (String) data.get("access_code") : null;

        Payment payment = Payment.builder()
                .reference(reference)
                .accountNumber(request.accountNumber())
                .email(request.email())
                .amount(request.amount())
                .currency(currency)
                .status(PaymentStatus.CREATED)
                .description(request.description())
                .build();

        Payment savedPayment = paymentRepository.save(payment);

        return new PaymentOrderDto(
                savedPayment.getId(),
                reference,
                authorizationUrl,
                savedPayment.getAmount(),
                accessCode,
                request.accountNumber(),
                currency,
                PaymentStatus.CREATED.name(),
                publicKey
        );

    }

    @Transactional
    public void handleWebhook(Map<String, Object> payload) {
        String event = (String) payload.get("event");
        log.info("Received Paystack webhook event: {}", event);

        Map<String, Object> data = (Map<String, Object>) payload.get("data");
        if (data == null) {
            log.warn("Paystack webhook missing data object for event {}", event);
            return;
        }

        String reference = (String) data.get("reference");
        if (reference == null || reference.isBlank()) {
            log.warn("Paystack webhook missing reference for event {}", event);
            return;
        }

        if ("charge.success".equals(event)) {
            handleChargeScuccess(reference, data);
        } else if ("charge.failed".equals(event)) {
            handleChargeFailed(reference, data);
        } else {
            log.warn("Unhandled Paystack webhook event: {}", event);
        }



    }



    private void handleChargeScuccess(String reference, Map<String, Object> data) {
        Payment payment = paymentRepository.findByReference(reference)
                .orElseThrow(() -> new RuntimeException("Payment not found for reference: " + reference));

        if (payment.getStatus() == PaymentStatus.COMPLETED) {
            log.info("Payment reference={} already marked COMPLETED, skipping duplicate webhook", reference);
            return;
        }
        Object rawId = data.get("id");
        if (rawId != null) {
            payment.setGatewayTransactionId(rawId.toString());
        }

        Map<String, Object> eventPayload = new HashMap<>();
        eventPayload.put("paymentId", payment.getId());
        eventPayload.put("reference", reference);
        eventPayload.put("amount", payment.getAmount());
        eventPayload.put("currency", payment.getCurrency());
        eventPayload.put("accountNumber", payment.getAccountNumber());
        eventPayload.put("gatewayTransactionId", payment.getGatewayTransactionId());



        payment.setStatus(PaymentStatus.COMPLETED);
        paymentRepository.save(payment);
        kafkaTemplate.send(PAYMENT_SUCCESSFUL_TOPIC, payment.getId(), eventPayload);
        log.info("Published {} for paymentId={} reference={}",
                PAYMENT_SUCCESSFUL_TOPIC, payment.getId(), payment.getReference());
    }

    private void handleChargeFailed(String reference, Map<String, Object> data) {
        Payment payment = paymentRepository.findByReference(reference)
                .orElseThrow(() -> new RuntimeException("Payment not found for reference: " + reference));

        if (payment.getStatus() == PaymentStatus.FAILED || payment.getStatus() == PaymentStatus.COMPLETED) {
            log.info("Payment reference={} already marked FAILED, skipping duplicate webhook", reference);
            return;
        }

        Object rawId = data.get("id");
        if (rawId != null) {
            payment.setGatewayTransactionId(rawId.toString());
        }

        String failureReason = (String) data.get("gateway_response");
        payment.setFailureReason(failureReason);
        payment.setStatus(PaymentStatus.FAILED);
        paymentRepository.save(payment);

        Map<String, Object> eventPayload = new HashMap<>();
        eventPayload.put("paymentId", payment.getId());
        eventPayload.put("reference", reference);
        eventPayload.put("amount", payment.getAmount());
        eventPayload.put("currency", payment.getCurrency());
        eventPayload.put("accountNumber", payment.getAccountNumber());
        eventPayload.put("gatewayTransactionId", payment.getGatewayTransactionId());
        eventPayload.put("failureReason", failureReason);

        kafkaTemplate.send(PAYMENT_FAILED_TOPIC, payment.getId(), eventPayload);
        log.info("Published {} for paymentId={} reference={}",
                PAYMENT_FAILED_TOPIC, payment.getId(), payment.getReference());
    }

}
