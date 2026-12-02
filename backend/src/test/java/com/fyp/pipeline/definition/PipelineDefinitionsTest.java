package com.fyp.pipeline.definition;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.fyp.config.PipelineKind;
import com.fyp.pipeline.definition.impl.DemoTweetPipeline;
import com.fyp.pipeline.definition.impl.TwitterXPipeline;

class PipelineDefinitionsTest {

    @Test
    void buildsTheDemoDefinitionForKindOne() {
        assertThat(PipelineDefinitions.of(PipelineKind.DEMO_TWEET))
                .isInstanceOf(DemoTweetPipeline.class);
    }

    @Test
    void buildsTheXDefinitionForKindTwo() {
        assertThat(PipelineDefinitions.of(PipelineKind.TWITTER_X))
                .isInstanceOf(TwitterXPipeline.class);
    }

    /** The message names the choices that work, because the fix is one word in config.yaml. */
    @Test
    void refusesTheKindsThatAreDeclaredButNotBuiltYet() {
        assertThatThrownBy(() -> PipelineDefinitions.of(PipelineKind.NEXMARK))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("nexmark")
                .hasMessageContaining("1 (demo_tweet)")
                .hasMessageContaining("2 (twitter_x)");
    }
}
