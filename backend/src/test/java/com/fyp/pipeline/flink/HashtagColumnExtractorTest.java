package com.fyp.pipeline.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.fyp.model.TwitterXPost;
import com.fyp.model.UnifiedEvent;

class HashtagColumnExtractorTest {

    private final HashtagColumnExtractor extractor = new HashtagColumnExtractor("M1");

    @Test
    void readsTheJsonArrayIntoTheSameUpperCaseDomainAsTheKindOneExtractor() {
        assertThat(HashtagColumnExtractor.extractCategories("[\"gaza\",\"AI\"]"))
                .containsExactly("GAZA", "AI");
        assertThat(HashtagColumnExtractor.extractCategories("[\"FreePalestine\"]"))
                .containsExactly("FREEPALESTINE");
        assertThat(HashtagColumnExtractor.extractCategories("[\"gaza_genocide\"]"))
                .containsExactly("GAZA_GENOCIDE");
    }

    @Test
    void emitsNothingForTheEmptyColumn() {
        assertThat(HashtagColumnExtractor.extractCategories("null")).isEmpty();
        assertThat(HashtagColumnExtractor.extractCategories("[]")).isEmpty();
        assertThat(HashtagColumnExtractor.extractCategories("")).isEmpty();
        assertThat(HashtagColumnExtractor.extractCategories(null)).isEmpty();
    }

    @Test
    void keepsRepeatedTagsAsSeparateContributions() {
        assertThat(HashtagColumnExtractor.extractCategories("[\"ai\",\"AI\"]"))
                .containsExactly("AI", "AI");
    }

    @Test
    void onePostBecomesOneEventPerTag() throws Exception {
        List<UnifiedEvent> events = flatten(new TwitterXPost("user_a", "[\"python\",\"AI\"]", 1_600L));

        assertThat(events).containsExactly(
                new UnifiedEvent("M1@user_a@1600#PYTHON", "user_a", 1L, "PYTHON", 1_600L, "M1"),
                new UnifiedEvent("M1@user_a@1600#AI", "user_a", 1L, "AI", 1_600L, "M1"));
    }

    @Test
    void aPostWithNoHashtagsEmitsNoEvents() throws Exception {
        assertThat(flatten(new TwitterXPost("user_a", "null", 1_000L))).isEmpty();
    }

    @Test
    void failsLoudlyOnAColumnThatIsNotAJsonArrayOfStrings() {
        assertThatThrownBy(() -> HashtagColumnExtractor.extractCategories("gaza"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("gaza");
    }

    private List<UnifiedEvent> flatten(TwitterXPost post) throws Exception {
        RecordingCollector<UnifiedEvent> collector = new RecordingCollector<>();
        extractor.flatMap(post, collector);
        return collector.records();
    }
}
