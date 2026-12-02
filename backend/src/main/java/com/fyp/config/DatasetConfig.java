package com.fyp.config;

import java.util.Locale;

/**
 * The datasets block: one target name and one entry per supported dataset.
 *
 * <p>Python resolved the target with {@code getattr(self, target_dataset)}; a record has no such
 * escape hatch, so the mapping is written out. Nothing here selects a pipeline -- that is
 * {@code pipeline.pipeline_config}, one choice for the whole run. A window override is not a
 * selection either: it is a fact about the data's own timeline.
 *
 * @param targetDataset which of the entries below to use
 * @param demoTweet the small generated fixture; its shape is pipeline kind 1
 * @param twitterX the luminati-io X sample; its shape is pipeline kind 2
 * @param nycTaxi reserved, no file configured yet
 * @param nexmark reserved, no file configured yet
 */
public record DatasetConfig(String targetDataset, DatasetEntry demoTweet, DatasetEntry twitterX,
        DatasetEntry nycTaxi, DatasetEntry nexmark) {

    public DatasetEntry resolveTarget() {
        DatasetEntry entry = entryFor(normalisedTarget());
        if (entry == null) {
            throw new IllegalStateException("Dataset config not found: " + targetDataset);
        }
        if (entry.file() == null || entry.file().isBlank()) {
            throw new IllegalStateException("Dataset file path not set: " + targetDataset);
        }
        return entry;
    }

    /** A copy for a job run that named its dataset on the command line instead of in the file. */
    public DatasetConfig withTarget(String targetDataset) {
        return new DatasetConfig(targetDataset, demoTweet, twitterX, nycTaxi, nexmark);
    }

    /**
     * The tick rule has to hold for every window a run could use, not just the pipeline fallback: an
     * entry's override is read from the same file, so a straddling pair is caught here or nowhere.
     */
    public void validateWindows(PipelineConfig pipeline) {
        validateWindow(pipeline, "demo_tweet", demoTweet);
        validateWindow(pipeline, "twitter_x", twitterX);
        validateWindow(pipeline, "nyc_taxi", nycTaxi);
        validateWindow(pipeline, "nexmark", nexmark);
    }

    private static void validateWindow(PipelineConfig pipeline, String name, DatasetEntry entry) {
        if (entry != null && entry.windowSizeSeconds() != null) {
            pipeline.validateTicksForWindow(name, entry.windowSizeSeconds());
        }
    }

    private String normalisedTarget() {
        return targetDataset == null ? "" : targetDataset.replace('-', '_').toLowerCase(Locale.ROOT);
    }

    private DatasetEntry entryFor(String key) {
        return switch (key) {
            case "demo_tweet" -> demoTweet;
            case "twitter_x" -> twitterX;
            case "nyc_taxi" -> nycTaxi;
            case "nexmark" -> nexmark;
            default -> null;
        };
    }
}
