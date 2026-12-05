package com.fstevanovic.outbox.shipping.store;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class ProcessedEvents {

    private final JdbcClient jdbc;

    /**
     * Records the event and says whether this is the first time it was seen. The primary key decides,
     * atomically, even when two consumers receive the same event at the same moment.
     */
    public boolean markFirstTime(UUID eventId) {
        return jdbc.sql("INSERT INTO processed_event (event_id) VALUES (:id) ON CONFLICT (event_id) DO NOTHING")
                .param("id", eventId)
                .update() == 1;
    }

    public long count() {
        return jdbc.sql("SELECT count(*) FROM processed_event").query(Long.class).single();
    }
}
