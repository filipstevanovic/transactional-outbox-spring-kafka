package com.fstevanovic.outbox.order.repository;

import com.fstevanovic.outbox.order.domain.Order;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {
}
