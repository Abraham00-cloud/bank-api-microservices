package com.bank.paymentservice.controller;

import com.bank.paymentservice.dto.CreatePaymentRequest;
import com.bank.paymentservice.dto.PaymentOrderDto;
import com.bank.paymentservice.service.PaymentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("api/v1/payments")
@RequiredArgsConstructor
@Slf4j
public class PaymentController {
    private final PaymentService paymentService;

    @PostMapping("/create-order")
    public ResponseEntity<PaymentOrderDto> createPaymentOrder(
            @Valid @RequestBody CreatePaymentRequest createPaymentRequest
    ) {
        return ResponseEntity.status(HttpStatus.CREATED).body(paymentService.createPaymentOrder(createPaymentRequest));
    }

    @PostMapping("/webhook")
    public ResponseEntity<String> handleWebhook(@RequestBody Map<String, Object> webhookPayload) {
        paymentService.handleWebhook(webhookPayload);
        return ResponseEntity.ok("webhook handled successfully");
    }
}
