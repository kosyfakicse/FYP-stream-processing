package com.fyp.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fyp.config.AppConfig;
import com.fyp.config.ApplicationConfig;
import com.fyp.config.DatasetConfig;
import com.fyp.config.DatasetEntry;
import com.fyp.config.FlinkConfig;
import com.fyp.config.PipelineConfig;
import com.fyp.model.Attribution;
import com.fyp.model.Interaction;
import com.fyp.model.State;
import com.fyp.model.Vertex;
import com.fyp.model.WindowOutput;
import com.fyp.service.AttributionService;
import com.fyp.storage.RunResults;
import com.fyp.storage.impl.DuckDbExecutor;
import com.fyp.storage.repository.ProvenanceRepository;

/**
 * The kind-2 shape end to end: an X-shaped csv in, day windows and attribution out, provenance read
 * back. The rows are deliberately not in time order and one post has no hashtags, so the test would
 * notice a loader that stopped sorting or a source box that stopped seeing tagless posts.
 */
class TwitterXPipelineEndToEndTest {

    private static final long DAY_ONE = Instant.parse("2024-05-29T00:00:00Z").toEpochMilli();
    private static final long DAY_TWO = Instant.parse("2024-05-30T00:00:00Z").toEpochMilli();
    private static final long DAY_MILLIS = 86_400_000L;

    private static final String CSV = "id,user_posted,name,description,date_posted,hashtags\n"
            + "\"3\",\"user_c\",\"C\",\"third\",\"2024-05-30T00:00:01.000Z\",\"[\"\"python\"\"]\"\n"
            + "\"1\",\"user_a\",\"A\",\"tagless\",\"2024-05-29T06:29:00.000Z\",\"null\"\n"
            + "\"4\",\"user_d\",\"D\",\"also tagless\",\"2024-05-30T00:00:02.000Z\",\"null\"\n"
            + "\"2\",\"user_b\",\"B\",\"second\",\"2024-05-29T06:30:33.000Z\","
            + "\"[\"\"python\"\",\"\"AI\"\"]\"\n";

    @TempDir
    Path tempDir;

    private Path datasetCsv;
    private AppConfig config;
    private String jdbcUrl;
    private DuckDbExecutor executor;

    @BeforeEach
    void setUp() throws IOException {
        datasetCsv = tempDir.resolve("twitter-posts.csv");
        Files.writeString(datasetCsv, CSV, StandardCharsets.UTF_8);
        Path dbFile = tempDir.resolve("attribution.duckdb");
        jdbcUrl = DuckDbExecutor.urlFor(dbFile);

        // The window comes from the entry, not the pipeline fallback: 60 there, 86400 here, so these
        // tests fail unless the override wins. Kind 2 reads no demo_post companion, so that slot is null.
        config = new AppConfig(
                new DatasetConfig("twitter_x", null, null,
                        new DatasetEntry("test x dump", datasetCsv.toString(), 86_400), null, null),
                new PipelineConfig("2", new FlinkConfig(1), 60, 60, 60, 100, dbFile.toString()),
                new ApplicationConfig(tempDir.resolve("uploads").toString(), 0));

        executor = new DuckDbExecutor(jdbcUrl);
    }

    @Test
    void runsTheXShapeIntoDayWindowsWithPerVertexAttribution() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            RunResults results = service.fetchAll(runId);

            assertThat(results.outputs()).extracting(WindowOutput::category)
                    .containsExactly("AI", "PYTHON", "PYTHON");
            assertThat(results.totalCounted()).isEqualTo(3);

            WindowOutput ai = results.outputs().get(0);
            assertThat(ai.windowStart()).isEqualTo(DAY_ONE);
            assertThat(ai.windowEnd()).isEqualTo(DAY_ONE + DAY_MILLIS);
            assertThat(ai.outputCount()).isEqualTo(1);
            assertThat(ai.attribution()).isEqualTo(new Attribution(Map.of("M1", 1L)));

            WindowOutput pythonDayOne = results.outputs().get(1);
            assertThat(pythonDayOne.windowStart()).isEqualTo(DAY_ONE);
            assertThat(pythonDayOne.attribution()).isEqualTo(new Attribution(Map.of("M1", 1L)));

            WindowOutput pythonDayTwo = results.outputs().get(2);
            assertThat(pythonDayTwo.windowStart()).isEqualTo(DAY_TWO);
            assertThat(pythonDayTwo.attribution()).isEqualTo(new Attribution(Map.of("M1", 1L)));
        }
    }

    /**
     * The feed box counts all four posts, the tagless ones included, the source operator's box counts the
     * same rows, while the map's box counts the three events -- which is the measurement {@code K1},
     * {@code S1} and {@code M1} exist to keep apart.
     */
    @Test
    void measuresTheTaglessPostsAtTheSourceButNotDownstream() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            ProvenanceRepository provenance = new ProvenanceRepository(executor);

            assertThat(provenance.findVertices(runId)).extracting(Vertex::description)
                    .contains("csv dataset twitter_x (4 rows)",
                            "ingest and unify, one record per row",
                            "hashtags column, one event per hashtag",
                            "duckdb sink, window_outputs, tin_interactions and tin_states");

            assertThat(lastQuantityOf(provenance.findStates(runId), "K1")).isEqualTo(4L);
            assertThat(lastQuantityOf(provenance.findStates(runId), "S1")).isEqualTo(4L);
            assertThat(lastQuantityOf(provenance.findStates(runId), "M1")).isEqualTo(3L);

            // S1's box names K1 and M1's names S1, at the box's own quantity; the feed's map stays empty.
            assertThat(lastStateOf(provenance.findStates(runId), "K1").attribution())
                    .isEqualTo(Attribution.empty());
            assertThat(lastStateOf(provenance.findStates(runId), "S1").attribution())
                    .isEqualTo(new Attribution(Map.of("K1", 4L)));
            assertThat(lastStateOf(provenance.findStates(runId), "M1").attribution())
                    .isEqualTo(new Attribution(Map.of("S1", 3L)));

            List<Interaction> interactions = provenance.findInteractions(runId);
            assertThat(carried(interactions, "K1", "S1")).isEqualTo(4L);
            assertThat(carried(interactions, "S1", "M1")).isEqualTo(4L);
            assertThat(carried(interactions, "M1", "W1")).isEqualTo(3L);
            assertThat(carried(interactions, "W1", "Sink1")).isEqualTo(3L);
        }
    }

    /** The box is cumulative, so its last row is its total after the run. */
    private static State lastStateOf(List<State> states, String vertexId) {
        return states.stream()
                .filter(state -> state.vertexId().equals(vertexId))
                .reduce((first, second) -> second)
                .orElseThrow();
    }

    private static long lastQuantityOf(List<State> states, String vertexId) {
        return lastStateOf(states, vertexId).quantity();
    }

    private static long carried(List<Interaction> interactions, String from, String to) {
        return interactions.stream()
                .filter(row -> row.sourceVertex().equals(from) && row.targetVertex().equals(to))
                .mapToLong(Interaction::quantity)
                .sum();
    }
}
