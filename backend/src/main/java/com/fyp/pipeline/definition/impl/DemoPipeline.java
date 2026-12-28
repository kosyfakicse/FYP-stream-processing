package com.fyp.pipeline.definition.impl;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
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
 * Pipeline kind 1, {@code demo}: two feeds of hashtagged text in, per-category counts per tumbling
 * window out.
 *
 * <p>This is the worked example the other kinds are written against, and it fans in the way the
 * reference schema does: a twitter-mimic tweets feed {@code K1 -> S1 -> M1} and a meta-mimic posts feed
 * {@code K2 -> S2 -> M2} both hand their events to the one window {@code W1}, which counts per category
 * and fires into {@code Sink1}. The two maps are why a window output's attribution can carry two keys
 * ({@code {"M1": a, "M2": b}}) instead of one, and the eight observer branches under the two chains
 * record what each box holds and what each edge carried.
 */
public final class DemoPipeline implements IPipelineDefinition {

    /**
     * The key for the branches that measure a whole operator rather than one hashtag. The feed and
     * source boxes count rows and the map boxes count events, so none of them has a category to key by
     * -- putting the hashtag split on their rows would describe a tally the operator never held.
     */
    private static final String WHOLE_OPERATOR = "all";

    @Override
    public BuiltPipeline build(StreamExecutionEnvironment env, AppConfig config, RunContext run,
            Path datasetCsv) {
        List<Tweet> tweets = new CsvDatasetLoader(datasetCsv).readAll();
        Path postCsv = Path.of(config.datasets().resolveDemoPost().file());
        List<Tweet> posts = new CsvDatasetLoader(postCsv).readAll();
        int windowSizeSeconds = config.windowSizeSeconds();

        // The mints describe the two chains under them -- feed, source, map for K1/S1/M1, the same three
        // for K2/S2/M2, then the shared window and sink. The graph is written here rather than from
        // inside an operator because both datasets are loaded before the job starts, so no operator
        // knows its name or its row count.
        ProvenanceGraph graph = new ProvenanceGraph(run.runId());
        Vertex k1 = graph.mint(OperatorKind.FEED,
                "twitter-mimic tweets, csv dataset " + run.dataset() + " (" + tweets.size() + " rows)");
        Vertex s1 = graph.mint(OperatorKind.SOURCE, "ingest and unify, one record per row");
        Vertex m1 = graph.mint(OperatorKind.MAP, "tweet hashtag extractor, one event per hashtag");
        Vertex k2 = graph.mint(OperatorKind.FEED,
                "meta-mimic posts, csv dataset demo_post (" + posts.size() + " rows)");
        Vertex s2 = graph.mint(OperatorKind.SOURCE, "ingest and unify, one record per row");
        Vertex m2 = graph.mint(OperatorKind.MAP, "post hashtag extractor, one event per hashtag");
        Vertex w1 = graph.mint(OperatorKind.WINDOW,
                windowSizeSeconds + "s tumbling count, keyed by category");
        Vertex sink = graph.mint(OperatorKind.SINK,
                "duckdb sink, window_outputs, tin_interactions and tin_states");
        graph.connect(k1, s1);
        graph.connect(s1, m1);
        graph.connect(k2, s2);
        graph.connect(s2, m2);
        graph.connect(m1, w1);
        graph.connect(m2, w1);
        graph.connect(w1, sink);
        RunVertices chain = new RunVertices(run.runId(), w1.vertexId(), sink.vertexId());

        DataStream<Tweet> tweetsRead = env.fromData(tweets)
                // On the tweets, not on the events: a stage only knows which interval it is in if the
                // time was attached upstream of it, and the extractor is where tweets stop existing.
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Tweet>forMonotonousTimestamps()
                        .withTimestampAssigner(new TweetTimestampAssigner()));
        DataStream<Tweet> postsRead = env.fromData(posts)
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Tweet>forMonotonousTimestamps()
                        .withTimestampAssigner(new TweetTimestampAssigner()));
        DataStream<UnifiedEvent> tweetEvents = tweetsRead.flatMap(new HashtagExtractor(m1.vertexId()));
        DataStream<UnifiedEvent> postEvents = postsRead.flatMap(new HashtagExtractor(m2.vertexId()));
        // The union is the fan-in: both maps hand their events to one window, and each event remembers
        // which map emitted it so the attribution on the firing can split by origin.
        DataStream<UnifiedEvent> eventsEmitted = tweetEvents.union(postEvents);

        Duration stateTick = Duration.ofSeconds(config.pipeline().stateTickSeconds());
        Duration interactionTick = Duration.ofSeconds(config.pipeline().interactionTickSeconds());

        List<DataStream<ProvenanceRecord>> provenance = new ArrayList<>();
        provenance.addAll(observe(tweetsRead, tweetEvents, chain, k1, s1, m1, w1, stateTick,
                interactionTick));
        provenance.addAll(observe(postsRead, postEvents, chain, k2, s2, m2, w1, stateTick,
                interactionTick));
        DataStream<ProvenanceRecord> firings = eventsEmitted
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(windowSizeSeconds)))
                .process(new CategoryAttributionFunction())
                .map(ProvenanceRecord::ofFiring);
        provenance.add(firings);

        return new BuiltPipeline(graph, chain, provenance);
    }

    /**
     * The four observers one feed chain carries: the boxes of its feed, source and map vertices and the
     * map -> window interactions. They are separate branches rather than one pass because
     * keyBy(category) means no operator ever sees the whole chain, and because a tick's interval is its
     * own knob -- the box and the handoff on the same edge can be recorded at different rates. The
     * feed's and the source's boxes sit on the same row stream: the source operator is a logical vertex
     * here, so the records the feed delivers and the records it hands the map are the same ones,
     * hashtag-free rows included -- the map is where those stop existing.
     */
    private static List<DataStream<ProvenanceRecord>> observe(DataStream<Tweet> rows,
            DataStream<UnifiedEvent> events, RunVertices chain, Vertex feed, Vertex source,
            Vertex map, Vertex window, Duration stateTick, Duration interactionTick) {
        DataStream<ProvenanceRecord> feedBox = rows
                .keyBy((KeySelector<Tweet, String>) tweet -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<Tweet>(chain, feed.vertexId(), null, source.vertexId()));
        DataStream<ProvenanceRecord> sourceBox = rows
                .keyBy((KeySelector<Tweet, String>) tweet -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<Tweet>(chain, source.vertexId(), feed.vertexId(),
                        map.vertexId()));
        DataStream<ProvenanceRecord> mapBox = events
                .keyBy((KeySelector<UnifiedEvent, String>) event -> WHOLE_OPERATOR)
                .window(TumblingEventTimeWindows.of(stateTick))
                .process(new BoxRecorder<UnifiedEvent>(chain, map.vertexId(), source.vertexId(),
                        null));
        DataStream<ProvenanceRecord> mapInteractions = events
                .keyBy((KeySelector<UnifiedEvent, String>) UnifiedEvent::category)
                .window(TumblingEventTimeWindows.of(interactionTick))
                .process(new InteractionRecorder(chain, map.vertexId(), window.vertexId()));
        return List.of(feedBox, sourceBox, mapBox, mapInteractions);
    }
}
