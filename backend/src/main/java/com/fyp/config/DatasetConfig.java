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
 * @param demo the small generated tweets fixture; its shape is pipeline kind 1
 * @param demoPost the companion posts fixture kind 1 reads as its second feed ({@code K2}); never a
 *        target itself
 * @param twitterX the luminati-io X sample; its shape is pipeline kind 2
 * @param nycTaxi reserved, no file configured yet
 * @param nexmark reserved, no file configured yet
 */
public record DatasetConfig(String targetDataset, DatasetEntry demo, DatasetEntry demoPost,
        DatasetEntry twitterX, DatasetEntry nycTaxi, DatasetEntry nexmark) {

    public DatasetEntry resolveTarget() {
        return requireFile(targetDataset, entryFor(normalisedTarget()));
    }

    /**
     * The second feed kind 1 reads beside its target: the posts csv behind {@code K2}. It is not a
     * target of its own -- {@code run.bat job demo_post} still finds no entry, there is no
     * {@code entryFor} case -- so a missing file fails the run, not the config load.
     */
    public DatasetEntry resolveDemoPost() {
        return requireFile("demo_post", demoPost);
    }

    /** A copy for a job run that named its dataset on the command line instead of in the file. */
    public DatasetConfig withTarget(String targetDataset) {
        return new DatasetConfig(targetDataset, demo, demoPost, twitterX, nycTaxi, nexmark);
    }

    /**
     * The tick rule has to hold for every window a run could use, not just the pipeline fallback: an
     * entry's override is read from the same file, so a straddling pair is caught here or nowhere.
     */
    public void validateWindows(PipelineConfig pipeline) {
        validateWindow(pipeline, "demo", demo);
        validateWindow(pipeline, "demo_post", demoPost);
        validateWindow(pipeline, "twitter_x", twitterX);
        validateWindow(pipeline, "nyc_taxi", nycTaxi);
        validateWindow(pipeline, "nexmark", nexmark);
    }

    private static DatasetEntry requireFile(String name, DatasetEntry entry) {
        if (entry == null) {
            throw new IllegalStateException("Dataset config not found: " + name);
        }
        if (entry.file() == null || entry.file().isBlank()) {
            throw new IllegalStateException("Dataset file path not set: " + name);
        }
        return entry;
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
            case "demo" -> demo;
            case "twitter_x" -> twitterX;
            case "nyc_taxi" -> nycTaxi;
            case "nexmark" -> nexmark;
            default -> null;
        };
    }
}
