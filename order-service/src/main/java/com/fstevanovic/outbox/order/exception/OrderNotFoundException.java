package com.fstevanovic.outbox.order.exception;

import java.util.UUID;

public class OrderNotFoundException extends RuntimeException {

    public OrderNotFoundException(UUID id) {
        super("The order with ID = " + id + " does not exist");
    }
}
