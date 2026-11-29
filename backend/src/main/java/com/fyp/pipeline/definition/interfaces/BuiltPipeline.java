package com.fyp.pipeline.definition.interfaces;

import java.util.List;

import org.apache.flink.streaming.api.datastream.DataStream;

import com.fyp.model.ProvenanceRecord;
import com.fyp.model.RunVertices;
import com.fyp.pipeline.graph.ProvenanceGraph;

/**
 * What a {@link IPipelineDefinition} hands back to the service.
 *
 * @param graph the operators and edges the definition minted, inserted by the service so every kind
 *        writes its topology through the same code path
 * @param chain the ids the observers and the sink are keyed by
 * @param provenance the record streams still to be unioned into the single DuckDB sink
 */
public record BuiltPipeline(ProvenanceGraph graph, RunVertices chain,
        List<DataStream<ProvenanceRecord>> provenance) {
}
