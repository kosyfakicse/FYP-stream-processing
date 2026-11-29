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
import com.fyp.model.Tweet;
import com.fyp.model.UnifiedEvent;
import com.fyp.model.Vertex;
import com.fyp.pipeline.definition.interfaces.BuiltPipeline;
import com.fyp.pipeline.definition.interfaces.IPipelineDefinition;
import com.fyp.pipeline.flink.BoxRecorder;
import com.fyp.pipeline.flink.CategoryAttributionFunction;
import com.fyp.pipeline.flink.HashtagExtractor;
import com.fyp.pipeline.flink.InteractionRecorder;
import com.fyp.pipeline.flink.TweetTimestampAssigner;
import com.fyp.pipeline.graph.ProvenanceGraph;
import com.fyp.pipeline.graph.ProvenanceGraph.OperatorKind;
import com.fyp.pipeline.loader.CsvDatasetLoader;

/**
 * Pipeline kind 1, {@code demo_tweet}: tweets csv in, per-category counts per tumbling window out.
 *
 * <p>This is the worked example the other kinds are written against. Its four operators are
 * {@code K1} csv source, {@code M1} hashtag extractor, {@code W1} tumbling count and {@code S1}
 * DuckDB sink, and the four observer branches under them record what each box holds and what each
 * edge carried.
 */
public final class DemoTweetPipeline implements IPipelineDefinition {

    /**
     * The key for the branches that measure a whole operator rather than one hashtag. {@code K1} counts
     * rows and {@code M1} counts events, so neither has a category to key by -- putting the hashtag split
     * on their rows would describe a tally the operator never held.
     */
    private static final String WHOLE_CHAIN = "all";

    @Override
    public BuiltPipeline build(StreamExecutionEnvironment env, AppConfig config, RunContext run,
            Path datasetCsv) {
        List<Tweet> tweets = new CsvDatasetLoader(datasetCsv).readAll();
        int windowSizeSeconds = config.windowSizeSeconds();

        // These four mints describe the chain under them in the same order: source, map, window, sink.
        // The graph is written here rather than from inside an operator because the dataset is loaded
        // before the job starts, so no operator knows its name or its row count.
        ProvenanceGraph graph = new ProvenanceGraph(run.runId());
        Vertex k1 = graph.mint(OperatorKind.SOURCE,
                "csv dataset " + run.dataset() + " (" + tweets.size() + " rows)");
        Vertex m1 = graph.mint(OperatorKind.MAP, "hashtag extractor, one event per hashtag");
        Vertex w1 = graph.mint(OperatorKind.WINDOW,
                windowSizeSeconds + "s tumbling count, keyed by category");
        Vertex s1 = graph.mint(OperatorKind.SINK,
                "duckdb sink, window_outputs, tin_interactions and tin_states");
        graph.connect(k1, m1);
        graph.connect(m1, w1);
        graph.connect(w1, s1);
        RunVertices chain = new RunVertices(run.runId(), k1.vertexId(), m1.vertexId(), w1.vertexId(),
                s1.vertexId());

        DataStream<Tweet> tweetsRead = env.fromData(tweets)
                // On the tweets, not on the events: a stage only knows which interval it is in if the
                // time was attached upstream of it, and the extractor is where tweets stop existing.
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Tweet>forMonotonousTimestamps()
                        .withTimestampAssigner(new TweetTimestampAssigner()));
        DataStream<UnifiedEvent> eventsEmitted = tweetsRead.flatMap(new HashtagExtractor());

        Duration stateTick = Duration.ofSeconds(config.pipeline().stateTickSeconds());
        Duration interactionTick = Duration.ofSeconds(config.pipeline().interactionTickSeconds());

        // Four observers over the chain, one per thing the graph has to say about it: what each of K1 and
        // M1 holds, and the K1 -> M1 and M1 -> W1 interactions. They are separate branches rather than one
        // pass because keyBy(category) means no operator ever sees the whole chain, and because a tick's
        // interval is its own knob -- the box and the handoff on the same edge can be recorded at
        // different rates. Each counts what arrived at its own upstream operator, which is what the
        // interaction inferred from a closed window could not: a tweet naming no hashtag reached K1 anyway.
        DataStream<ProvenanceRecord> sourceBox = tweetsRead
                .keyBy((KeySelector<Tweet, String>) tweet -> WHOLE_CHAIN)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<Tweet>(chain, k1.vertexId(), m1.vertexId()));
        DataStream<ProvenanceRecord> mapBox = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) event -> WHOLE_CHAIN)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<UnifiedEvent>(chain, m1.vertexId(), null));
        DataStream<ProvenanceRecord> mapInteractions = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(interactionTick))
                .process(new InteractionRecorder(chain, m1.vertexId(), w1.vertexId()));
        DataStream<ProvenanceRecord> firings = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(windowSizeSeconds)))
                .process(new CategoryAttributionFunction())
                .map(ProvenanceRecord::ofFiring);

        return new BuiltPipeline(graph, chain, List.of(sourceBox, mapBox, mapInteractions, firings));
    }
}
