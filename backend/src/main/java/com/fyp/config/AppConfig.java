package com.fyp.config;

/**
 * Root of the YAML tree loaded by {@link ConfigLoader}.
 *
 * <p>Three blocks in the order a reader needs them: which data exists, what the run does to it, and
 * what the API process needs besides. One block for each question, so a new key has exactly one
 * obvious home.
 *
 * @param datasets the dataset map and which entry is the target
 * @param pipeline the shape a run builds and its execution settings
 * @param application process settings the API reads
 */
public record AppConfig(DatasetConfig datasets, PipelineConfig pipeline, ApplicationConfig application) {

    /**
     * Width of one tumbling window for this run: the target entry's override when it sets one,
     * otherwise the pipeline fallback. Resolved in one place so both definitions apply the same
     * precedence.
     */
    public int windowSizeSeconds() {
        Integer override = datasets.resolveTarget().windowSizeSeconds();
        return override != null ? override : pipeline.windowSizeSeconds();
    }

    /**
     * A copy with the two words {@code run.bat job} may pass replaced; a blank word keeps the value
     * from the file. Only the command line job calls this -- the API always runs the file as written.
     */
    public AppConfig withSelections(String targetDataset, String pipelineConfig) {
        return new AppConfig(
                isBlank(targetDataset) ? datasets : datasets.withTarget(targetDataset),
                isBlank(pipelineConfig) ? pipeline : pipeline.withPipelineConfig(pipelineConfig),
                application);
    }

    private static boolean isBlank(String word) {
        return word == null || word.isBlank();
    }
}
