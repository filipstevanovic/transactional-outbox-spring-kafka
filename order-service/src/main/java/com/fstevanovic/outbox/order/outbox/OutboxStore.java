package com.fstevanovic.outbox.order.outbox;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * All SQL of the outbox. {@link #append} must run inside the caller's business transaction;
 * {@link #lockNextBatch} and the rest run inside the relay's transaction.
 */
@Repository
@RequiredArgsConstructor
public class OutboxStore {

    private final JdbcClient jdbc;

    /** Joins the current transaction: the event is committed or rolled back together with the business change. */
    public UUID append(String aggregateType, String aggregateId, String eventType, String payload) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                        INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload)
                        VALUES (:id, :type, :aggregateId, :eventType, :payload)""")
                .param("id", id)
                .param("type", aggregateType)
                .param("aggregateId", aggregateId)
                .param("eventType", eventType)
                .param("payload", payload)
                .update();
        return id;
    }

    /**
     * Locks and returns the next events to publish, oldest first.
     * <p>
     * {@code FOR UPDATE SKIP LOCKED} lets several relays run side by side without publishing the same
     * row. The {@code NOT EXISTS} clause keeps events of one aggregate in order: a later event is only
     * eligible once every earlier event of that aggregate has been published, so a batch never
     * contains two events for the same key, whichever relay picked them up.
     */
    public List<OutboxMessage> lockNextBatch(int limit) {
        return jdbc.sql("""
                        SELECT e.id, e.seq, e.aggregate_type, e.aggregate_id, e.event_type, e.payload, e.attempts
                        FROM outbox_event e
                        WHERE e.published_at IS NULL
                          AND NOT EXISTS (SELECT 1 FROM outbox_event earlier
                                          WHERE earlier.aggregate_id = e.aggregate_id
                                            AND earlier.published_at IS NULL
                                            AND earlier.seq < e.seq)
                        ORDER BY e.seq
                        LIMIT :limit
                        FOR UPDATE OF e SKIP LOCKED""")
                .param("limit", limit)
                .query((rs, row) -> new OutboxMessage(rs.getObject("id", UUID.class), rs.getLong("seq"),
                        rs.getString("aggregate_type"), rs.getString("aggregate_id"), rs.getString("event_type"),
                        rs.getString("payload"), rs.getInt("attempts")))
                .list();
    }

    public void markPublished(Collection<UUID> ids) {
        if (ids.isEmpty()) {
            return;
        }
        jdbc.sql("UPDATE outbox_event SET published_at = now() WHERE id IN (:ids)")
                .param("ids", ids)
                .update();
    }

    public void recordFailure(UUID id, String error) {
        jdbc.sql("UPDATE outbox_event SET attempts = attempts + 1, last_error = :error WHERE id = :id")
                .param("id", id)
                .param("error", error)
                .update();
    }

    public long countPending() {
        return jdbc.sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL")
                .query(Long.class).single();
    }

    public int deletePublishedBefore(Instant cutoff) {
        return jdbc.sql("DELETE FROM outbox_event WHERE published_at IS NOT NULL AND published_at < :cutoff")
                .param("cutoff", java.sql.Timestamp.from(cutoff))
                .update();
    }
}
