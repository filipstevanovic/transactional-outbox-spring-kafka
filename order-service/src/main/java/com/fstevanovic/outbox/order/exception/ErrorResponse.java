package com.fstevanovic.outbox.order.exception;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_EMPTY)
public record ErrorResponse(String message, List<String> details) {

    public ErrorResponse(String message) {
        this(message, List.of());
    }
}
