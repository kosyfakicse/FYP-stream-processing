package com.fyp.model;

/**
 * One hashtag contribution by one contributor at one instant: the unit the window aggregates over.
 *
 * <p>A tweet carrying three hashtags becomes three events, so this is a data class in memory only,
 * not a table. It follows the Event Schema in docs/design/schema.md.
 *
 * <p>The field is called {@code contributor} rather than {@code source} on purpose. In the stored network
 * "source" belongs to an operator -- {@code tin_interactions.source_vertex} names the vertex that handed
 * data over -- while this holds a user id. The user id stays on the event for its identity
 * ({@code eventId}), and the attribution map no longer names it: attribution is keyed by the upstream
 * vertex, see {@code docs/TIN.md}.
 *
 * <p>{@code originVertex} is the map vertex that emitted this event, {@code M1} for the tweets feed
 * and {@code M2} for the posts feed on the kind-1 demo. The window sums quantities per origin, which
 * is how one {@code window_outputs} row ends up attributed to both maps ({@code {"M1": a, "M2": b}})
 * and why the origin is part of {@code eventId} too: the same contributor and instant on two feeds
 * are two different contributions.
 *
 * @param eventId stable identifier for this contribution
 * @param contributor the user this event came from, kept for the event identity only
 * @param quantity how much this contributor added, always 1 at event level
 * @param category the upper-cased hashtag, without the leading hash
 * @param timestamp event time in epoch milliseconds
 * @param originVertex the map vertex that emitted this event
 */
public record UnifiedEvent(String eventId, String contributor, long quantity, String category,
        long timestamp, String originVertex) {

    public static UnifiedEvent of(String originVertex, String contributor, String category,
            long timestamp) {
        return new UnifiedEvent(
                originVertex + "@" + contributor + "@" + timestamp + "#" + category, contributor, 1L,
                category, timestamp, originVertex);
    }
}
