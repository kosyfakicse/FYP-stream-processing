package com.fyp.config;

/**
 * What the API process needs that is not part of the computation.
 *
 * <p>{@code server.port} is deliberately not here: Spring reads {@code application.properties}, not
 * this file, and {@code run.bat}'s reset and graph guards read the same properties file. A port in
 * both places would be two sources for one number.
 *
 * @param uploadsDir where {@code POST /datasets} stores uploaded csvs
 * @param uploadTtlDays how long an upload survives, zero meaning forever
 */
public record ApplicationConfig(String uploadsDir, int uploadTtlDays) {
}
