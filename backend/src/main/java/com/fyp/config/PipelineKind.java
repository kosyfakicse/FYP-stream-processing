package com.fyp.config;

import java.util.Arrays;
import java.util.Locale;

/**
 * The pipeline a run builds: which operators the job assembles and which vertices it mints. Selected
 * once per run by {@code pipeline.pipeline_config}, not per dataset, because the config is read once
 * and a run has one shape.
 *
 * <p>A closed set rather than a free string, because the factory in {@code pipeline.definition} will
 * switch on it, and an exhaustive switch is what makes a new kind come with a definition instead of a
 * silently accepted config value.
 */
public enum PipelineKind {
    DEMO_TWEET(1, "demo_tweet"),
    TWITTER_X(2, "twitter_x"),
    NEXMARK(3, "nexmark");

    private final int number;
    private final String key;

    PipelineKind(int number, String key) {
        this.number = number;
        this.key = key;
    }

    /** The digit a config can name instead of {@link #key()}. */
    public int number() {
        return number;
    }

    /** The YAML spelling, which is also what an error message can be pasted back into config.yaml. */
    public String key() {
        return key;
    }

    /**
     * Accepts the digit or the name, in the loose spellings the target name already accepts -- case
     * and dashes do not matter -- and names every valid choice when neither matches, because the
     * writer is one word from a fix.
     */
    public static PipelineKind parse(String selector) {
        String normalised = selector == null ? ""
                : selector.trim().toLowerCase(Locale.ROOT).replace('-', '_');
        for (PipelineKind kind : values()) {
            if (kind.key.equals(normalised) || String.valueOf(kind.number).equals(normalised)) {
                return kind;
            }
        }
        throw new IllegalStateException("pipeline_config '" + selector + "' is not one of "
                + String.join(", ", Arrays.stream(values())
                        .map(kind -> kind.number + " (" + kind.key + ")").toList()));
    }
}
