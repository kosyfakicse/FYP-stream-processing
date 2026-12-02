package com.fyp.config;

/**
 * The pipeline block: which shape a run builds, how Flink runs it, and where results are stored.
 *
 * @param pipelineConfig the shape, by digit or name -- {@code 1}, {@code demo_tweet}, ...
 * @param flink Flink job settings
 * @param windowSizeSeconds fallback width of each tumbling window; a dataset entry may override it
 * @param stateTickSeconds how often each vertex writes a row about what its box holds
 * @param interactionTickSeconds how often each edge writes a row about what it passed on
 * @param batchSize provenance records buffered per DuckDB batch write
 * @param duckdbFile path to the DuckDB file, relative to the directory the job runs from
 */
public record PipelineConfig(String pipelineConfig, FlinkConfig flink, int windowSizeSeconds,
        int stateTickSeconds, int interactionTickSeconds, int batchSize, String duckdbFile) {

    /**
     * The shape as a value the factory can switch on. A digit the comment in config.yaml explains and
     * a name both land here, so no caller parses the selector itself.
     *
     * @throws IllegalStateException when the selector is neither a known digit nor a known name
     */
    public PipelineKind kind() {
        return PipelineKind.parse(pipelineConfig);
    }

    /** A copy for a job run that named its shape on the command line instead of in the file. */
    public PipelineConfig withPipelineConfig(String pipelineConfig) {
        return new PipelineConfig(pipelineConfig, flink, windowSizeSeconds, stateTickSeconds,
                interactionTickSeconds, batchSize, duckdbFile);
    }

    /**
     * A tick that does not divide the window cannot be summed into it.
     *
     * <p>Tumbling intervals are anchored to the epoch, so a 7-second tick straddles two 60-second
     * windows and the invariant "the interactions into a box add up to what it reports" fails on the
     * boundary tick while every other row looks correct. Nothing in the stored data shows which
     * configuration produced that, so the check runs before the job is built rather than after.
     *
     * @throws IllegalStateException naming both values, because a bare "invalid config" cannot be acted on
     */
    public void validateTicks() {
        requireDivides("state_tick_seconds", stateTickSeconds, windowSizeSeconds, null);
        requireDivides("interaction_tick_seconds", interactionTickSeconds, windowSizeSeconds, null);
    }

    /**
     * The same rule for a window a dataset entry overrides, because a tick may divide the pipeline
     * fallback and still straddle the entry's own width.
     *
     * @param entry the dataset entry's name, so the message says which window failed
     */
    public void validateTicksForWindow(String entry, int windowSeconds) {
        requireDivides("state_tick_seconds", stateTickSeconds, windowSeconds, entry);
        requireDivides("interaction_tick_seconds", interactionTickSeconds, windowSeconds, entry);
    }

    private void requireDivides(String key, int tickSeconds, int windowSeconds, String entry) {
        String windowName = entry == null ? "window_size_seconds"
                : "window_size_seconds of dataset entry '" + entry + "'";
        if (tickSeconds <= 0) {
            throw new IllegalStateException(key + " must be positive, is " + tickSeconds
                    + " (" + windowName + " is " + windowSeconds + ")");
        }
        if (windowSeconds % tickSeconds != 0) {
            throw new IllegalStateException(key + " = " + tickSeconds + " does not divide"
                    + " " + windowName + " = " + windowSeconds + ", so the tick rows of one window"
                    + " would straddle two of them");
        }
    }
}
