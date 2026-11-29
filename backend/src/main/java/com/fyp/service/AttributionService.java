package com.fyp.service;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.fyp.RunContext;
import com.fyp.config.AppConfig;
import com.fyp.model.ProvenanceRecord;
import com.fyp.model.RunGraph;
import com.fyp.model.WindowOutput;
import com.fyp.pipeline.definition.PipelineDefinitions;
import com.fyp.pipeline.definition.interfaces.BuiltPipeline;
import com.fyp.pipeline.definition.interfaces.IPipelineDefinition;
import com.fyp.pipeline.sink.DuckDbSink;
import com.fyp.storage.Run;
import com.fyp.storage.RunResults;
import com.fyp.storage.SchemaInitializer;
import com.fyp.storage.impl.DuckDbExecutor;
import com.fyp.storage.interfaces.ISqlExecutor;
import com.fyp.storage.repository.ProvenanceRepository;
import com.fyp.storage.repository.RunRepository;
import com.fyp.storage.repository.WindowOutputRepository;

/**
 * The whole pipeline as two calls, which is the shape the project is built around:
 *
 * <pre>
 * String runId = service.run(csvPath);
 * RunResults results = service.fetchAll(runId);
 * </pre>
 *
 * <p>Replaces {@code main()} in {@code legacy/src/fyp_attribution/main.py}, where the topology was
 * wired inside a script that could only run against Kafka. The dataset is the source here, so the
 * job is bounded and finishes.
 *
 * <p>The shape itself lives in {@code pipeline.definition}, one class per
 * {@code pipeline.pipeline_config}. This class owns everything that must happen the same way for
 * every kind: the run row, the topology insert, the single sink and {@code env.execute}.
 */
public final class AttributionService implements AutoCloseable {

    private final AppConfig config;
    private final ISqlExecutor executor;
    private final String jdbcUrl;

    public AttributionService(AppConfig config, ISqlExecutor executor, String jdbcUrl) {
        this.config = config;
        this.executor = executor;
        this.jdbcUrl = jdbcUrl;
    }

    /** Opens the DuckDB file named in the config, eg {@code ../data/attribution.duckdb}. */
    public static AttributionService fromConfig(AppConfig config) {
        String url = DuckDbExecutor.urlFor(Path.of(config.pipeline().duckdbFile()));
        return new AttributionService(config, new DuckDbExecutor(url), url);
    }

    /**
     * Creates the tables from {@code schema.sql} on this service's database, if they are not there
     * already.
     *
     * <p>Every statement is {@code CREATE TABLE IF NOT EXISTS}, so this is a no-op on a database that
     * has been used before. The tables belong to the file rather than to this connection, so the one
     * call also covers the upload service's separate connection to the same file.
     */
    public void ensureSchema() {
        SchemaInitializer.applyTo(executor);
    }

    /**
     * Builds the configured pipeline kind over the dataset, stores the results and the network of
     * operators that produced them under a freshly generated run id, and returns that id.
     *
     * <p>The command line route: {@code runs.dataset} records the configured dataset name, because
     * that is the only name this caller has.
     */
    public String run(Path datasetCsv) throws Exception {
        return run(datasetCsv, config.datasets().targetDataset());
    }

    /**
     * The same run over a file the caller can name.
     *
     * @param datasetLabel what {@code runs.dataset} records -- the {@code ds-...} id of a stored
     *        upload, so the run row points back at the file it read
     */
    public String run(Path datasetCsv, String datasetLabel) throws Exception {
        RunContext run = RunContext.start(config, datasetLabel);
        // Before the run row: a kind the enum declares but no class implements refuses here, so a
        // refused run leaves nothing behind.
        IPipelineDefinition definition = PipelineDefinitions.of(config.pipeline().kind());
        ensureSchema();
        RunRepository runs = new RunRepository(executor);
        runs.recordStart(run);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.pipeline().flink().parallelism());
        BuiltPipeline built = definition.build(env, config, run, datasetCsv);
        ProvenanceRepository provenance = new ProvenanceRepository(executor);
        provenance.insertVertices(built.graph().vertices());
        provenance.insertEdges(built.graph().edges());

        // One stream into the sink, because the writer is the only thing in the job allowed to open the
        // database: DuckDB takes one read-write process per file, the API server is that process during a
        // run, and the at-least-once guard is one flush plus a natural unique key.
        built.provenance().stream()
                .reduce(DataStream::union)
                .orElseThrow(() -> new IllegalStateException("pipeline built no provenance streams"))
                .sinkTo(new DuckDbSink(jdbcUrl, built.chain(), config.pipeline().batchSize()));

        env.execute(config.pipeline().kind().key() + " " + run.runId());

        runs.recordFinish(run.runId(), Instant.now());
        return run.runId();
    }

    /** Every window result one run produced, which is what the run id is for. */
    public RunResults fetchAll(String runId) {
        List<WindowOutput> outputs = new WindowOutputRepository(executor).findByRunId(runId);
        return new RunResults(runId, outputs);
    }

    /** The recorded row for one run, empty for an id that never ran. */
    public Optional<Run> findRun(String runId) {
        return new RunRepository(executor).find(runId);
    }

    /** Every run this database holds, newest first. */
    public List<Run> listRuns() {
        return new RunRepository(executor).findAll();
    }

    /**
     * The provenance one run left behind: its operators, the flows between them, and what each held and
     * passed on. An id that never ran gives four empty lists, like every other read here -- the run row
     * is what says whether an id is a run at all, which is why the route checks it first.
     */
    public RunGraph findGraph(String runId) {
        ProvenanceRepository provenance = new ProvenanceRepository(executor);
        return new RunGraph(provenance.findVertices(runId), provenance.findEdges(runId),
                provenance.findStates(runId), provenance.findInteractions(runId));
    }

    @Override
    public void close() {
        executor.close();
    }
}
