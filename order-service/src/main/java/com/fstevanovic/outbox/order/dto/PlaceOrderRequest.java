package com.fstevanovic.outbox.order.dto;

import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record PlaceOrderRequest(
        @NotBlank @Size(max = 100) String customerId,
        @NotNull @Positive @DecimalMax("9999999999.99") BigDecimal amount) {
}
