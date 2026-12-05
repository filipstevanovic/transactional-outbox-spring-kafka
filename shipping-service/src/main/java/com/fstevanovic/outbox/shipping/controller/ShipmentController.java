package com.fstevanovic.outbox.shipping.controller;

import com.fstevanovic.outbox.shipping.store.Shipment;
import com.fstevanovic.outbox.shipping.store.ShipmentStore;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/shipments")
@RequiredArgsConstructor
public class ShipmentController {

    private final ShipmentStore shipments;

    @GetMapping("/{orderId}")
    public ResponseEntity<Shipment> get(@PathVariable String orderId) {
        return shipments.findByOrderId(orderId).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }
}
