package com.fyp.model;

/**
 * One row of the Twitter/X dump, projected to the three columns the pipeline counts.
 *
 * <p>{@code hashtags} is the dump's {@code hashtags} column as it appears in the CSV -- a JSON array
 * string such as {@code ["gaza","AI"]}, or the literal {@code null}, which is 767 of the 1000 rows in
 * the downloaded sample. It stays unparsed here for the same reason {@link Tweet#text()} stays
 * unparsed: reading the row is the loader's job, deciding what counts is the map operator's.
 *
 * @param contributor the author's handle, from {@code user_posted}
 * @param hashtags the {@code hashtags} column, a JSON array of tag strings
 * @param timestamp event time in epoch milliseconds, from {@code date_posted}
 */
public record TwitterXPost(String contributor, String hashtags, long timestamp) {
}
