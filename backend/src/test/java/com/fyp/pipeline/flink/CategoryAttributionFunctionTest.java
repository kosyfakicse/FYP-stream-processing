package com.fyp.pipeline.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fyp.model.Attribution;
import com.fyp.model.UnifiedEvent;
import com.fyp.model.WindowOutput;

class CategoryAttributionFunctionTest {

    @Test
    void sumsEveryEventUnderItsOriginMapAndCountsEveryEvent() {
        List<UnifiedEvent> events = List.of(
                UnifiedEvent.of("M1", "user_1", "PYTHON", 1_000L),
                UnifiedEvent.of("M1", "user_2", "PYTHON", 1_200L),
                UnifiedEvent.of("M1", "user_2", "PYTHON", 1_400L));

        WindowOutput output = CategoryAttributionFunction.aggregate("PYTHON", 1_000L, 2_000L, events);

        assertThat(output.category()).isEqualTo("PYTHON");
        assertThat(output.windowStart()).isEqualTo(1_000L);
        assertThat(output.windowEnd()).isEqualTo(2_000L);
        assertThat(output.outputCount()).isEqualTo(3);
        assertThat(output.attribution().sourceQuantities()).containsExactly(Map.entry("M1", 3L));
        assertThat(output.attribution().total()).isEqualTo(3);
    }

    /**
     * The kind-1 fan-in: two maps emit into one window, so its attribution carries one key per map that
     * actually fired, never a key for a map that did not.
     */
    @Test
    void groupsEachMapUnderItsOwnSourceKey() {
        List<UnifiedEvent> events = List.of(
                UnifiedEvent.of("M1", "user_1", "PYTHON", 1_000L),
                UnifiedEvent.of("M2", "meta_user_1", "PYTHON", 1_100L),
                UnifiedEvent.of("M1", "user_2", "PYTHON", 1_200L),
                UnifiedEvent.of("M2", "meta_user_2", "PYTHON", 1_300L),
                UnifiedEvent.of("M2", "meta_user_2", "PYTHON", 1_400L));

        WindowOutput output = CategoryAttributionFunction.aggregate("PYTHON", 1_000L, 2_000L, events);

        assertThat(output.outputCount()).isEqualTo(5);
        assertThat(output.attribution().sourceQuantities())
                .containsExactly(Map.entry("M1", 2L), Map.entry("M2", 3L));
        assertThat(output.attribution().toJson()).isEqualTo("{\"M1\":2,\"M2\":3}");
        assertThat(output.attribution().total()).isEqualTo(5);
    }

    @Test
    void addsQuantitiesRatherThanCountingRows() {
        List<UnifiedEvent> events = List.of(
                new UnifiedEvent("e1", "user_1", 7L, "PYTHON", 1_000L, "M1"),
                new UnifiedEvent("e2", "user_1", 3L, "PYTHON", 1_200L, "M1"));

        WindowOutput output = CategoryAttributionFunction.aggregate("PYTHON", 1_000L, 2_000L, events);

        assertThat(output.outputCount()).isEqualTo(2);
        assertThat(output.attribution().quantityOf("M1")).isEqualTo(10L);
    }

    /**
     * The window counts events and deduplicates nothing, because the id it would deduplicate on names an
     * (operator, instant, tag) triple rather than a tweet. Two identical ids are two observations of one
     * hashtag, which is the truth; the tweet total is measured upstream by {@code BoxRecorder} now, on the
     * stream that still carries whole tweets -- see {@code AttributionWindowJobTest}.
     */
    @Test
    void countsEveryEventItIsGivenWithoutCollapsingRepeats() {
        List<UnifiedEvent> events = List.of(
                UnifiedEvent.of("M1", "user_1", "PYTHON", 1_000L),
                UnifiedEvent.of("M1", "user_1", "PYTHON", 1_000L),
                UnifiedEvent.of("M1", "user_2", "PYTHON", 1_200L));

        WindowOutput output = CategoryAttributionFunction.aggregate("PYTHON", 1_000L, 2_000L, events);

        assertThat(output.outputCount()).isEqualTo(3);
        assertThat(output.attribution().quantityOf("M1")).isEqualTo(3L);
        assertThat(output.attribution().total()).isEqualTo(3);
    }

    @Test
    void anEmptyWindowStillReportsZeroSources() {
        WindowOutput output = CategoryAttributionFunction.aggregate("PYTHON", 1_000L, 2_000L,
                List.of());

        assertThat(output.outputCount()).isZero();
        assertThat(output.attribution().sourceQuantities()).isEmpty();
    }

    @Test
    void writesAttributionAsSortedJsonAndReadsItBack() {
        Attribution attribution = new Attribution(Map.of("M2", 1L, "M1", 3L));

        assertThat(attribution.toJson()).isEqualTo("{\"M1\":3,\"M2\":1}");
        assertThat(Attribution.fromJson(attribution.toJson())).isEqualTo(attribution);
    }

    @Test
    void rejectsAttributionJsonThatIsNotAMap() {
        assertThat(org.assertj.core.api.Assertions.catchThrowableOfType(
                () -> Attribution.fromJson("[1,2]"), IllegalStateException.class))
                .hasMessageContaining("source->quantity map");
    }
}
