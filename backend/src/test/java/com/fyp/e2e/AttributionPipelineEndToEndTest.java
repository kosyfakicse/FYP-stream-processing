package com.fyp.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fyp.RunContext;
import com.fyp.config.AppConfig;
import com.fyp.config.ApplicationConfig;
import com.fyp.config.ConfigLoader;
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
import com.fyp.storage.repository.RunRepository;
import com.fyp.storage.repository.WindowOutputRepository;

/**
 * CSV in, DuckDB file out, results read back by run id. This is the test that would notice a
 * regression anywhere between the loaders and the sink, and it runs the kind-1 demo as it ships: two
 * feeds ({@code K1 -> S1 -> M1} tweets, {@code K2 -> S2 -> M2} posts) converging on one window.
 */
class AttributionPipelineEndToEndTest {

    /** The target feed: four tweets, five events. */
    private static final String CSV = "user_id,text,timestamp\n"
            + "user_1,Loving #python today,1000\n"
            + "user_2,#python is awesome,1200\n"
            + "user_3,Check out #java,1400\n"
            + "user_4,#python and #streaming,1600\n";

    /** The companion meta-mimic feed kind 1 reads beside its target: two posts, three events. */
    private static final String POST_CSV = "user_id,text,timestamp\n"
            + "meta_user_1,Sharing #python,1100\n"
            + "meta_user_2,#java and #python,1300\n";

    @TempDir
    Path tempDir;

    private Path datasetCsv;
    private AppConfig config;
    private String jdbcUrl;
    private DuckDbExecutor executor;

    @BeforeEach
    void setUp() throws IOException {
        datasetCsv = tempDir.resolve("tweets.csv");
        Files.writeString(datasetCsv, CSV, StandardCharsets.UTF_8);
        Path postCsv = tempDir.resolve("demo_post.csv");
        Files.writeString(postCsv, POST_CSV, StandardCharsets.UTF_8);
        Path dbFile = tempDir.resolve("attribution.duckdb");
        jdbcUrl = DuckDbExecutor.urlFor(dbFile);

        config = new AppConfig(
                new DatasetConfig("demo",
                        new DatasetEntry("test data", datasetCsv.toString(), null),
                        new DatasetEntry("test posts", postCsv.toString(), null),
                        null, null, null),
                new PipelineConfig("1", new FlinkConfig(1), 1, 1, 1, 100, dbFile.toString()),
                new ApplicationConfig(tempDir.resolve("uploads").toString(), 0));

        executor = new DuckDbExecutor(jdbcUrl);
    }


    @Test
    void runReturnsAnIdThatRetrievesExactlyThatRunsResults() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            RunResults results = service.fetchAll(runId);

            assertThat(runId).matches("run-\\d{8}-\\d{4}-[0-9a-f]{4}");
            assertThat(results.runId()).isEqualTo(runId);
            assertThat(results.outputs())
                    .extracting(WindowOutput::category)
                    .containsExactly("JAVA", "PYTHON", "STREAMING");
            assertThat(results.totalCounted()).isEqualTo(8);

            WindowOutput python = results.outputs().stream()
                    .filter(output -> output.category().equals("PYTHON"))
                    .findFirst()
                    .orElseThrow();
            assertThat(python.windowStart()).isEqualTo(1_000L);
            assertThat(python.windowEnd()).isEqualTo(2_000L);
            assertThat(python.outputCount()).isEqualTo(5);
            // Both maps fed this category: three tweet events from M1 and two post events from M2.
            assertThat(python.attribution()).isEqualTo(new Attribution(Map.of("M1", 3L, "M2", 2L)));
        }
    }

    /**
     * A declared-but-unbuilt kind is refused before the run row, so a shape the job cannot build
     * leaves nothing behind. {@code config-test.yaml} selects 3 (nexmark).
     */
    @Test
    void refusesAKindWithNoPipelineBeforeWritingTheRunRow() throws Exception {
        AppConfig unbuiltKind = ConfigLoader.load("config-test.yaml");

        try (AttributionService service = new AttributionService(unbuiltKind, executor, jdbcUrl)) {
            assertThatThrownBy(() -> service.run(datasetCsv))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("nexmark")
                    .hasMessageContaining("1 (demo)");

            service.ensureSchema();
            assertThat(new RunRepository(executor).findAll()).isEmpty();
        }
    }

    /**
     * The run records the two chains it used and what each box held. Six of the state rows are the
     * boxes the two feeds, two source operators and two maps carry -- tag-blind and cumulative, with
     * each non-feed box naming the vertex that supplied it and each feed's left empty because nothing
     * feeds it -- and three are the windows, which is what a firing reports about itself.
     */
    @Test
    void recordsTheOperatorsAndTheBoxOfEveryVertexThatHasOne() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            ProvenanceRepository provenance = new ProvenanceRepository(executor);

            assertThat(provenance.findVertices(runId)).extracting(Vertex::vertexType)
                    .containsExactlyInAnyOrder("feed", "feed", "source", "source", "map", "map",
                            "window", "sink");
            assertThat(provenance.findVertices(runId)).extracting(Vertex::description)
                    .contains("twitter-mimic tweets, csv dataset demo (4 rows)",
                            "meta-mimic posts, csv dataset demo_post (2 rows)",
                            "ingest and unify, one record per row",
                            "tweet hashtag extractor, one event per hashtag",
                            "post hashtag extractor, one event per hashtag",
                            "duckdb sink, window_outputs, tin_interactions and tin_states");
            assertThat(provenance.findEdges(runId))
                    .extracting(edge -> edge.sourceVertex() + "->" + edge.targetVertex())
                    .containsExactlyInAnyOrder("K1->S1", "S1->M1", "K2->S2", "S2->M2", "M1->W1",
                            "M2->W1", "W1->Sink1");

            List<State> windows = provenance.findStates(runId).stream()
                    .filter(state -> state.vertexId().equals("W1")).toList();
            assertThat(windows).extracting(State::category).containsExactly("JAVA", "PYTHON", "STREAMING");
            assertThat(windows).allSatisfy(state -> {
                assertThat(state.timeStart()).isEqualTo(1_000L);
                assertThat(state.timeEnd()).isEqualTo(2_000L);
                assertThat(state.firedAt()).isEqualTo(2_000L);
                assertThat(state.quantity()).isEqualTo(state.attribution().total());
            });
            assertThat(windowOf(windows, "JAVA").attribution())
                    .isEqualTo(new Attribution(Map.of("M1", 1L, "M2", 1L)));
            assertThat(windowOf(windows, "PYTHON").attribution())
                    .isEqualTo(new Attribution(Map.of("M1", 3L, "M2", 2L)));
            // Only the tweets feed named this tag, so its attribution names M1 alone.
            assertThat(windowOf(windows, "STREAMING").attribution())
                    .isEqualTo(new Attribution(Map.of("M1", 1L)));

            // Invariant 4, and the one that used to be unprovable: each feed's own box, not a count
            // inferred from the events that survived its extractor. The source operator's box is the
            // same traffic, read where the records leave S1 or S2.
            List<State> states = provenance.findStates(runId);
            assertThat(boxOf(states, "K1")).satisfies(state -> {
                assertThat(state.category()).isNull();
                assertThat(state.quantity()).isEqualTo(4L);
                assertThat(state.attribution()).isEqualTo(Attribution.empty());
            });
            assertThat(boxOf(states, "S1")).satisfies(state -> {
                assertThat(state.category()).isNull();
                assertThat(state.quantity()).isEqualTo(4L);
                assertThat(state.attribution()).isEqualTo(new Attribution(Map.of("K1", 4L)));
            });
            assertThat(boxOf(states, "M1")).satisfies(state -> {
                assertThat(state.quantity()).isEqualTo(5L);
                // The map's value is the box's own quantity (events), not the S1 -> M1 interaction (4
                // tweets): the extractor is where one row became more than one event.
                assertThat(state.attribution()).isEqualTo(new Attribution(Map.of("S1", 5L)));
            });
            assertThat(boxOf(states, "K2")).satisfies(state -> {
                assertThat(state.category()).isNull();
                assertThat(state.quantity()).isEqualTo(2L);
                assertThat(state.attribution()).isEqualTo(Attribution.empty());
            });
            assertThat(boxOf(states, "S2")).satisfies(state -> {
                assertThat(state.category()).isNull();
                assertThat(state.quantity()).isEqualTo(2L);
                assertThat(state.attribution()).isEqualTo(new Attribution(Map.of("K2", 2L)));
            });
            assertThat(boxOf(states, "M2")).satisfies(state -> {
                assertThat(state.quantity()).isEqualTo(3L);
                assertThat(state.attribution()).isEqualTo(new Attribution(Map.of("S2", 3L)));
            });
        }
    }

    /**
     * Each interaction is measured where it happens, so the units of the edges stay distinct: four
     * tweets went over {@code K1 -> S1} and {@code S1 -> M1}, five hashtag events over {@code M1 -> W1},
     * and on the posts arm two rows and three events over {@code K2 -> S2}, {@code S2 -> M2} and
     * {@code M2 -> W1}. The first count used to be inferred from the events that survived the extractor,
     * which is why it could only ever equal the second.
     */
    @Test
    void recordsEachInteractionWhereItHappened() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            List<Interaction> interactions = new ProvenanceRepository(executor).findInteractions(runId);

            assertThat(interactions).hasSize(12);
            Interaction intoTheSource = interactionOn(interactions, "K1", "S1", null);
            assertThat(intoTheSource.quantity()).isEqualTo(4L);
            assertThat(intoTheSource.attribution()).isEqualTo(new Attribution(Map.of("K1", 4L)));
            Interaction intoTheMap = interactionOn(interactions, "S1", "M1", null);
            assertThat(intoTheMap.quantity()).isEqualTo(4L);
            assertThat(intoTheMap.attribution()).isEqualTo(new Attribution(Map.of("S1", 4L)));
            Interaction intoTheSecondSource = interactionOn(interactions, "K2", "S2", null);
            assertThat(intoTheSecondSource.quantity()).isEqualTo(2L);
            assertThat(intoTheSecondSource.attribution())
                    .isEqualTo(new Attribution(Map.of("K2", 2L)));
            Interaction intoTheSecondMap = interactionOn(interactions, "S2", "M2", null);
            assertThat(intoTheSecondMap.quantity()).isEqualTo(2L);
            assertThat(intoTheSecondMap.attribution()).isEqualTo(new Attribution(Map.of("S2", 2L)));

            List<Interaction> fromTweetMap = interactions.stream()
                    .filter(row -> row.sourceVertex().equals("M1") && row.targetVertex().equals("W1"))
                    .toList();
            assertThat(fromTweetMap).extracting(Interaction::category, Interaction::quantity)
                    .containsExactlyInAnyOrder(tuple("JAVA", 1L), tuple("PYTHON", 3L),
                            tuple("STREAMING", 1L));
            assertThat(fromTweetMap).extracting(row -> row.attribution().sourceQuantities().keySet())
                    .containsOnly(Set.of("M1"));

            List<Interaction> fromPostMap = interactions.stream()
                    .filter(row -> row.sourceVertex().equals("M2")).toList();
            assertThat(fromPostMap).extracting(Interaction::targetVertex).containsOnly("W1");
            assertThat(fromPostMap).extracting(Interaction::category, Interaction::quantity)
                    .containsExactlyInAnyOrder(tuple("JAVA", 1L), tuple("PYTHON", 2L));
            assertThat(fromPostMap).allSatisfy(row -> assertThat(row.attribution())
                    .isEqualTo(new Attribution(Map.of("M2", row.quantity()))));

            // The sink was handed exactly what the window counted, which is the pair a checker compares.
            assertThat(interactions).filteredOn(row -> row.sourceVertex().equals("W1"))
                    .extracting(Interaction::targetVertex)
                    .containsOnly("Sink1");
            assertThat(interactions).filteredOn(row -> row.sourceVertex().equals("W1"))
                    .extracting(Interaction::category, Interaction::quantity)
                    .containsExactlyInAnyOrder(tuple("JAVA", 2L), tuple("PYTHON", 5L),
                            tuple("STREAMING", 1L));

            assertThat(interactions).allSatisfy(row -> {
                assertThat(row.timestamp()).isEqualTo(2_000L);
                assertThat(row.quantity()).isEqualTo(row.attribution().total());
            });
        }
    }

    private static State boxOf(List<State> states, String vertexId) {
        return states.stream().filter(state -> state.vertexId().equals(vertexId))
                .findFirst().orElseThrow();
    }

    private static State windowOf(List<State> windows, String category) {
        return windows.stream().filter(state -> state.category().equals(category))
                .findFirst().orElseThrow();
    }

    private static Interaction interactionOn(List<Interaction> interactions, String from, String to,
            String category) {
        return interactions.stream()
                .filter(row -> row.sourceVertex().equals(from)
                        && row.targetVertex().equals(to)
                        && (category == null ? row.category() == null : category.equals(row.category())))
                .findFirst().orElseThrow();
    }

    @Test
    void aSecondRunIntoTheSameFileKeepsItsOwnResultsAndItsOwnKeys() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String first = service.run(datasetCsv);
            String second = service.run(datasetCsv);

            assertThat(second).isNotEqualTo(first);
            assertThat(new WindowOutputRepository(executor).countByRunId(first)).isEqualTo(3);
            assertThat(new WindowOutputRepository(executor).countByRunId(second)).isEqualTo(3);
            assertThat(new WindowOutputRepository(executor).findByRunId(first))
                    .extracting(WindowOutput::category)
                    .containsExactly("JAVA", "PYTHON", "STREAMING");

            // Every run calls its window operator W1, so the graph is only storable at all because the
            // vertex ids are scoped to a run rather than to the database.
            ProvenanceRepository provenance = new ProvenanceRepository(executor);
            assertThat(provenance.findVertices(first)).extracting(Vertex::vertexId)
                    .containsExactlyInAnyOrder("K1", "S1", "M1", "K2", "S2", "M2", "W1", "Sink1");
            assertThat(provenance.findVertices(second)).extracting(Vertex::vertexId)
                    .containsExactlyInAnyOrder("K1", "S1", "M1", "K2", "S2", "M2", "W1", "Sink1");
            assertThat(provenance.findStates(first)).hasSize(9);
            assertThat(provenance.findStates(second)).hasSize(9);
            assertThat(provenance.findInteractions(first)).hasSize(12);
            assertThat(provenance.findInteractions(second)).hasSize(12);
        }
    }

    @Test
    void recordsTheRunRowWithItsDatasetAndConfigSnapshot() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);

            RunRepository runs = new RunRepository(executor);
            RunContext recorded = runs.findByRunId(runId).orElseThrow();

            assertThat(recorded.runId()).isEqualTo(runId);
            assertThat(recorded.dataset()).isEqualTo("demo");
            assertThat(recorded.configJson()).contains("\"target_dataset\":\"demo\"");
            assertThat(executor.query("SELECT finished_at FROM runs WHERE run_id = ?", List.of(runId))
                    .get(0).getObject(0)).isNotNull();
        }
    }
}
