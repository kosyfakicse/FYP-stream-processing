package com.fyp.pipeline.definition.interfaces;

import java.nio.file.Path;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.fyp.RunContext;
import com.fyp.config.AppConfig;

/**
 * One pipeline shape: the operators a run assembles and the vertices it mints for them, selected by
 * {@code pipeline.pipeline_config}.
 *
 * <p>A definition builds topology and nothing else. The run row, the topology insert, the single
 * sink and {@code env.execute} stay in {@code AttributionService}, so every kind is measured and
 * stored the same way and only the middle of the job differs.
 *
 * <p>{@link #build} must mint vertices in the order it assembles the operators: ids come from
 * per-kind counters, so an unstable order would rename vertices between runs of the same kind.
 */
public interface IPipelineDefinition {

    /**
     * Loads the dataset, writes the topology into {@code env} and returns the graph it minted, the
     * ids its observers are keyed by, and the record streams the service still has to sink.
     */
    BuiltPipeline build(StreamExecutionEnvironment env, AppConfig config, RunContext run,
            Path datasetCsv);
}
