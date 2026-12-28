package com.fyp.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PipelineKindTest {

    @Test
    void acceptsTheDigitsTheConfigCommentsList() {
        assertThat(PipelineKind.parse("1")).isEqualTo(PipelineKind.DEMO);
        assertThat(PipelineKind.parse("2")).isEqualTo(PipelineKind.TWITTER_X);
        assertThat(PipelineKind.parse("3")).isEqualTo(PipelineKind.NEXMARK);
    }

    @Test
    void acceptsTheNamesAndToleratesCaseAndHyphens() {
        assertThat(PipelineKind.parse("demo")).isEqualTo(PipelineKind.DEMO);
        assertThat(PipelineKind.parse("DEMO")).isEqualTo(PipelineKind.DEMO);
        assertThat(PipelineKind.parse("TWITTER-X")).isEqualTo(PipelineKind.TWITTER_X);
        assertThat(PipelineKind.parse(" nexmark ")).isEqualTo(PipelineKind.NEXMARK);
    }

    /** The message has to name the valid choices, because the fix is to paste one of them back in. */
    @Test
    void refusesAnUnknownSelectorAndNamesTheChoices() {
        assertThatThrownBy(() -> PipelineKind.parse("flink_sql"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("flink_sql")
                .hasMessageContaining("1 (demo), 2 (twitter_x), 3 (nexmark)");
    }

    /** A config written before the selector existed binds null; the message should still list choices. */
    @Test
    void refusesAMissingSelectorTheSameWay() {
        assertThatThrownBy(() -> PipelineKind.parse(null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("pipeline_config")
                .hasMessageContaining("1 (demo)");
    }
}
