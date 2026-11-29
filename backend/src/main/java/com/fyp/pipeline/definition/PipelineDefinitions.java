package com.fyp.pipeline.definition;

import com.fyp.config.PipelineKind;
import com.fyp.pipeline.definition.impl.DemoTweetPipeline;
import com.fyp.pipeline.definition.impl.TwitterXPipeline;
import com.fyp.pipeline.definition.interfaces.IPipelineDefinition;

/**
 * The one place a selector from {@code pipeline_config} turns into a class.
 *
 * <p>The switch is exhaustive over {@link PipelineKind}, so a new kind comes with a definition
 * instead of a silent default, and a kind declared without one refuses here.
 */
public final class PipelineDefinitions {

    private PipelineDefinitions() {
    }

    /**
     * @throws IllegalStateException for a kind the enum declares but no class implements yet; the
     *         service calls this before writing the run row, so a refused kind leaves nothing behind
     */
    public static IPipelineDefinition of(PipelineKind kind) {
        return switch (kind) {
            case DEMO_TWEET -> new DemoTweetPipeline();
            case TWITTER_X -> new TwitterXPipeline();
            case NEXMARK -> throw new IllegalStateException("pipeline_config '" + kind.key()
                    + "' is declared but has no pipeline yet; the runnable shapes are 1 (demo_tweet)"
                    + " and 2 (twitter_x)");
        };
    }
}
