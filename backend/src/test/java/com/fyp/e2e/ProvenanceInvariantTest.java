package com.fyp.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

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
import com.fyp.model.RunGraph;
import com.fyp.model.State;
import com.fyp.model.WindowOutput;
import com.fyp.service.AttributionService;
import com.fyp.storage.impl.DuckDbExecutor;
import com.fyp.storage.repository.WindowOutputRepository;

/**
 * Invariants 1 to 3 of {@code docs/TIN.md}, run against the rows a finished job stored rather than
 * against the records its operators emitted. This is the file that answers "is the graph checkable" --
 * the other end-to-end test proves the rows exist and say the right thing about one interval, and these
 * prove the two tables agree with each other across several.
 *
 * <p>The fixture therefore needs what the shipped one does not: <b>two state ticks inside one window</b>
 * (window 4s, both ticks 1s, and the intervals are epoch-anchored so all seven rows share the window
 * {@code [0, 4000)}). With one interval a box has no previous row to subtract, so invariant 1 collapses
 * into "the box equals the edge", which is the same number read twice. Here the tweet feed's box is 3
 * then 5 against edges of 3 and 2, and only the subtraction makes them match -- and {@code PYTHON}'s
 * count of 5 is a sum of two separately measured rows per map, from both feeds.
 *
 * <p>Each check compares attribution maps as well as units: the interaction maps and the window state map
 * both name source vertices now, so a window state's attribution equals the {@code M1 -> W1} and
 * {@code M2 -> W1} maps summed over its window, and each box's map names the vertex feeding it.
 */
class ProvenanceInvariantTest {

    /** Five tweets, six events: {@code user_4} names two hashtags, which is the whole difficulty. */
    private static final String CSV = "user_id,text,timestamp\n"
            + "user_1,Loving #python today,1000\n"
            + "user_2,#python is awesome,1300\n"
            + "user_3,Check out #java,1800\n"
            + "user_4,#python and #streaming,2100\n"
            + "user_5,#java rules,2600\n";

    /** Two posts, three events: one in each tick, the second naming two tags. */
    private static final String POST_CSV = "user_id,text,timestamp\n"
            + "meta_user_1,#python update,1100\n"
            + "meta_user_2,#java and #python,2400\n";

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
                // The first run in the suite where the three intervals are not all the same size.
                new PipelineConfig("1", new FlinkConfig(1), 4, 1, 1, 100, dbFile.toString()),
                new ApplicationConfig(tempDir.resolve("uploads").toString(), 0));

        executor = new DuckDbExecutor(jdbcUrl);
    }

    /**
     * Invariant 1, on the six boxes. Each box is checked against the edge leaving it, and that is a rule
     * about units rather than a neat pattern: the feed and source boxes and the feed -> source and
     * source -> map edges all count rows, and each map's box and its map -> window edge both count
     * events. Checking a map's growth against the edge <i>entering</i> it would compare 2 tweets with
     * the 3 events that interval added, so the obvious reading of the invariant fails on a run that is
     * working -- the extractor is where the two units part.
     */
    @Test
    void eachBoxGrowsByExactlyWhatItsOperatorPassedOn() throws Exception {
        RunGraph graph = runOnce().graph();

        assertThat(growthOf(graph, "K1"))
                .containsExactly(entry(2_000L, 3L), entry(3_000L, 2L))
                .isEqualTo(carriedOver(graph, "K1", "S1"));
        assertThat(growthOf(graph, "S1"))
                .containsExactly(entry(2_000L, 3L), entry(3_000L, 2L))
                .isEqualTo(carriedOver(graph, "S1", "M1"));
        assertThat(growthOf(graph, "M1"))
                .containsExactly(entry(2_000L, 3L), entry(3_000L, 3L))
                .isEqualTo(carriedOver(graph, "M1", "W1"));
        assertThat(growthOf(graph, "K2"))
                .containsExactly(entry(2_000L, 1L), entry(3_000L, 1L))
                .isEqualTo(carriedOver(graph, "K2", "S2"));
        assertThat(growthOf(graph, "S2"))
                .containsExactly(entry(2_000L, 1L), entry(3_000L, 1L))
                .isEqualTo(carriedOver(graph, "S2", "M2"));
        assertThat(growthOf(graph, "M2"))
                .containsExactly(entry(2_000L, 1L), entry(3_000L, 2L))
                .isEqualTo(carriedOver(graph, "M2", "W1"));

        // Each box's map names the vertex that supplied it and equals the box's own quantity: a feed's
        // is empty because nothing feeds the feed, S1's names K1, M1's names S1, and S2/M2 follow K2.
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("K1"))
                .allSatisfy(state -> assertThat(state.attribution()).isEqualTo(Attribution.empty()));
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("S1"))
                .allSatisfy(state -> assertThat(state.attribution())
                        .isEqualTo(new Attribution(Map.of("K1", state.quantity()))));
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("M1"))
                .allSatisfy(state -> assertThat(state.attribution())
                        .isEqualTo(new Attribution(Map.of("S1", state.quantity()))));
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("K2"))
                .allSatisfy(state -> assertThat(state.attribution()).isEqualTo(Attribution.empty()));
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("S2"))
                .allSatisfy(state -> assertThat(state.attribution())
                        .isEqualTo(new Attribution(Map.of("K2", state.quantity()))));
        assertThat(graph.states())
                .filteredOn(state -> state.vertexId().equals("M2"))
                .allSatisfy(state -> assertThat(state.attribution())
                        .isEqualTo(new Attribution(Map.of("S2", state.quantity()))));
    }

    /**
     * Invariant 2. The per-category interactions are now measured on the edge instead of copied out of the
     * window, so this sum is a real cross-check: {@code PYTHON} reaches its count of 5 only by adding
     * the 3 tweet events and 2 post events across both ticks. Both maps' rows are summed, because
     * either one can feed the window.
     */
    @Test
    void theInteractionsIntoAWindowSumToTheResultItReports() throws Exception {
        Stored stored = runOnce();
        assertThat(stored.outputs()).extracting(WindowOutput::category, WindowOutput::windowEnd,
                WindowOutput::outputCount)
                .containsExactly(tuple("JAVA", 4_000L, 3L), tuple("PYTHON", 4_000L, 5L),
                        tuple("STREAMING", 4_000L, 1L));
        // JAVA and PYTHON were mentioned on both feeds, so each names two maps; STREAMING only on the
        // tweets feed, so it names M1 alone.
        assertThat(stored.outputs()).extracting(WindowOutput::attribution)
                .containsExactly(new Attribution(Map.of("M1", 2L, "M2", 1L)),
                        new Attribution(Map.of("M1", 3L, "M2", 2L)),
                        new Attribution(Map.of("M1", 1L)));

        assertThat(stored.outputs()).allSatisfy(output -> {
            Map<String, Long> intoWindow = new TreeMap<>();
            long carried = 0;
            for (Interaction row : stored.graph().interactions()) {
                if (row.targetVertex().equals("W1")
                        && output.category().equals(row.category())
                        && row.timestamp() > output.windowStart()
                        && row.timestamp() <= output.windowEnd()) {
                    carried += row.quantity();
                    row.attribution().sourceQuantities()
                            .forEach((vertex, quantity) -> intoWindow.merge(vertex, quantity, Long::sum));
                }
            }
            assertThat(carried).isEqualTo(output.outputCount());
            assertThat(new Attribution(intoWindow)).isEqualTo(output.attribution());
        });
    }

    /**
     * Invariant 3. The window reports itself twice, once as its own state and once as what it handed
     * downstream, and only the second of those passes through the sink's buffer -- so a writer that dropped
     * a record would part these two numbers while leaving every other row intact.
     */
    @Test
    void everyFiringReachesTheSinkWithTheQuantityItLeftTheWindowWith() throws Exception {
        RunGraph graph = runOnce().graph();

        Map<String, Long> held = new TreeMap<>();
        for (State row : graph.states()) {
            if (row.vertexId().equals("W1")) {
                held.put(row.category() + "@" + row.timeEnd(), row.quantity());
            }
        }
        Map<String, Long> passedOn = new TreeMap<>();
        for (Interaction row : graph.interactions()) {
            if (row.sourceVertex().equals("W1")) {
                assertThat(row.targetVertex()).isEqualTo("Sink1");
                passedOn.put(row.category() + "@" + row.timestamp(), row.quantity());
            }
        }

        assertThat(held).containsOnly(entry("JAVA@4000", 3L), entry("PYTHON@4000", 5L),
                entry("STREAMING@4000", 1L));
        assertThat(passedOn).isEqualTo(held);
    }

    private Stored runOnce() throws Exception {
        try (AttributionService service = new AttributionService(config, executor, jdbcUrl)) {
            String runId = service.run(datasetCsv);
            return new Stored(service.findGraph(runId),
                    new WindowOutputRepository(executor).findByRunId(runId));
        }
    }

    /** Everything one finished run left in the database, read back through the same calls the API uses. */
    private record Stored(RunGraph graph, List<WindowOutput> outputs) {
    }

    /** The box rows are cumulative, so an interval's traffic is the difference to the row before it. */
    private static Map<Long, Long> growthOf(RunGraph graph, String vertexId) {
        Map<Long, Long> growth = new TreeMap<>();
        long soFar = 0L;
        for (State row : graph.states().stream().filter(state -> state.vertexId().equals(vertexId))
                .sorted(Comparator.comparingLong(State::timeEnd)).toList()) {
            growth.put(row.timeEnd(), row.quantity() - soFar);
            soFar = row.quantity();
        }
        return growth;
    }

    /** What one edge carried per interval, summed because a map -> window edge writes a row per hashtag. */
    private static Map<Long, Long> carriedOver(RunGraph graph, String from, String to) {
        Map<Long, Long> quantity = new TreeMap<>();
        for (Interaction row : graph.interactions()) {
            if (row.sourceVertex().equals(from) && row.targetVertex().equals(to)) {
                quantity.merge(row.timestamp(), row.quantity(), Long::sum);
            }
        }
        return quantity;
    }
}
