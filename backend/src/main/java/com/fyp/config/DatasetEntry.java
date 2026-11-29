package com.fyp.config;

/**
 * One entry of the dataset map.
 *
 * <p>What the data is, plus the one processing fact that follows from the data itself: how wide a
 * window its timeline can fill. The pipeline an entry runs is still not its business --
 * {@code pipeline.pipeline_config} picks the shape for every run -- but a dump whose posts sit hours
 * apart and a demo spanning 58 seconds cannot share one window width.
 *
 * @param description human-readable note from the YAML
 * @param file path to the CSV, relative to the directory the job runs from; null until the file lands
 * @param windowSizeSeconds width of one tumbling window for this data; null means use
 *        {@code pipeline.window_size_seconds}
 */
public record DatasetEntry(String description, String file, Integer windowSizeSeconds) {
}
