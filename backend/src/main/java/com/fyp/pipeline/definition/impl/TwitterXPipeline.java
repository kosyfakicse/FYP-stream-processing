package com.fyp.pipeline.definition.impl;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import com.fyp.RunContext;
import com.fyp.config.AppConfig;
import com.fyp.model.ProvenanceRecord;
import com.fyp.model.RunVertices;
import com.fyp.model.TwitterXPost;
import com.fyp.model.UnifiedEvent;
import com.fyp.model.Vertex;
import com.fyp.pipeline.definition.interfaces.BuiltPipeline;
import com.fyp.pipeline.definition.interfaces.IPipelineDefinition;
import com.fyp.pipeline.flink.BoxRecorder;
import com.fyp.pipeline.flink.CategoryAttributionFunction;
import com.fyp.pipeline.flink.HashtagColumnExtractor;
import com.fyp.pipeline.flink.InteractionRecorder;
import com.fyp.pipeline.flink.TwitterXTimestampAssigner;
import com.fyp.pipeline.graph.ProvenanceGraph;
import com.fyp.pipeline.graph.ProvenanceGraph.OperatorKind;
import com.fyp.pipeline.loader.TwitterXDatasetLoader;

/**
 * Pipeline kind 2, {@code twitter_x}: the X dump csv in, per-category counts per tumbling window out.
 *
 * <p>One arm of the kind-1 shape -- {@code K1} csv feed, {@code S1} source operator, {@code M1}
 * hashtag extractor -- wired to its own {@code W1} tumbling count and {@code Sink1} DuckDB sink, with
 * only the ends swapped: the loader reads the X dump's real CSV and sorts it by {@code date_posted},
 * and the map reads the dump's {@code hashtags} column instead of scanning a tweet body. Everything
 * from {@code W1} down, including the five observer branches, is the kind-1 shape unchanged.
 */
public final class TwitterXPipeline implements IPipelineDefinition {

    /** The key for the branches that measure a whole operator rather than one hashtag. */
    private static final String WHOLE_OPERATOR = "all";

    @Override
    public BuiltPipeline build(StreamExecutionEnvironment env, AppConfig config, RunContext run,
            Path datasetCsv) {
        List<TwitterXPost> posts = new TwitterXDatasetLoader(datasetCsv).readAll();
        int windowSizeSeconds = config.windowSizeSeconds();

        ProvenanceGraph graph = new ProvenanceGraph(run.runId());
        Vertex k1 = graph.mint(OperatorKind.FEED,
                "csv dataset " + run.dataset() + " (" + posts.size() + " rows)");
        Vertex s1 = graph.mint(OperatorKind.SOURCE, "ingest and unify, one record per row");
        Vertex m1 = graph.mint(OperatorKind.MAP, "hashtags column, one event per hashtag");
        Vertex w1 = graph.mint(OperatorKind.WINDOW,
                windowSizeSeconds + "s tumbling count, keyed by category");
        Vertex sink = graph.mint(OperatorKind.SINK,
                "duckdb sink, window_outputs, tin_interactions and tin_states");
        graph.connect(k1, s1);
        graph.connect(s1, m1);
        graph.connect(m1, w1);
        graph.connect(w1, sink);
        RunVertices chain = new RunVertices(run.runId(), w1.vertexId(), sink.vertexId());

        DataStream<TwitterXPost> postsRead = env.fromData(posts)
                // On the posts, not on the events: the extractor is where posts stop existing, and
                // the source box has to see the ones that name no hashtag at all.
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<TwitterXPost>forMonotonousTimestamps()
                        .withTimestampAssigner(new TwitterXTimestampAssigner()));
        DataStream<UnifiedEvent> eventsEmitted =
                postsRead.flatMap(new HashtagColumnExtractor(m1.vertexId()));

        Duration stateTick = Duration.ofSeconds(config.pipeline().stateTickSeconds());
        Duration interactionTick = Duration.ofSeconds(config.pipeline().interactionTickSeconds());

        DataStream<ProvenanceRecord> feedBox = postsRead
                .keyBy((KeySelector<TwitterXPost, String>) post -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<TwitterXPost>(chain, k1.vertexId(), null, s1.vertexId()));
        DataStream<ProvenanceRecord> sourceBox = postsRead
                .keyBy((KeySelector<TwitterXPost, String>) post -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<TwitterXPost>(chain, s1.vertexId(), k1.vertexId(),
                        m1.vertexId()));
        DataStream<ProvenanceRecord> mapBox = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) event -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<UnifiedEvent>(chain, m1.vertexId(), s1.vertexId(), null));
        DataStream<ProvenanceRecord> mapInteractions = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(interactionTick))
                .process(new InteractionRecorder(chain, m1.vertexId(), w1.vertexId()));
        DataStream<ProvenanceRecord> firings = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(windowSizeSeconds)))
                .process(new CategoryAttributionFunction())
                .map(ProvenanceRecord::ofFiring);

        return new BuiltPipeline(graph, chain,
                List.of(feedBox, sourceBox, mapBox, mapInteractions, firings));
    }
}
