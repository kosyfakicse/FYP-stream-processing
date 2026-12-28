package com.fyp.pipeline.flink;

import java.util.HashMap;
import java.util.Map;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import com.fyp.model.Attribution;
import com.fyp.model.UnifiedEvent;
import com.fyp.model.WindowOutput;

/**
 * Fires one {@link WindowOutput} per hashtag per window: the total counted, and how much each map that
 * fed the window handed it.
 *
 * <p>The total counts events, not tweets -- the stream is one element per hashtag, so a contributor that
 * named the tag twice in one tweet is two here. The tweet behind those events is deliberately not
 * reconstructed from this list: it is measured upstream by {@code BoxRecorder}, on the stream that still
 * carries whole rows. Counting it here could only ever report the tweets that mentioned this tag, which
 * is what made the two edges of the chain look like the same measurement.
 *
 * <p>The attribution is {@code {mapVertex: quantity}} with one key per origin that fired in this
 * window, the same vertex-keyed form the {@code M1 -> W1} and {@code M2 -> W1} interaction rows carry:
 * a state's attribution names the upstream operators that supplied it, as the reference schema's
 * {@code W1: 2000, attribution: {M1: 450, M2: 775, M3: 775}} does, and deeper traversal is a query
 * over the interactions. The kind-1 demo feeds one window from two maps, so its rows carry M1 and M2
 * (a category only one feed mentioned names that map alone); kind 2 has one map and carries M1 only.
 * Each event names its origin map on the way in ({@link UnifiedEvent#originVertex()}).
 *
 * <p>Ports {@code CategoryAttributionProcessFunction} from
 * {@code legacy/src/fyp_attribution/pipeline/flink.py}. The input stream is already keyed by category,
 * so the key is the hashtag.
 */
public final class CategoryAttributionFunction
        extends ProcessWindowFunction<UnifiedEvent, WindowOutput, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(String category, Context context, Iterable<UnifiedEvent> events,
            Collector<WindowOutput> out) {
        out.collect(aggregate(category, context.window().getStart(), context.window().getEnd(), events));
    }

    /**
     * Sums the events' quantities per origin vertex. Kept separate from {@link #process} so the
     * attribution can be tested without a running job.
     */
    public static WindowOutput aggregate(String category, long windowStart, long windowEnd,
            Iterable<UnifiedEvent> events) {
        long outputCount = 0;
        Map<String, Long> byOrigin = new HashMap<>();
        for (UnifiedEvent event : events) {
            byOrigin.merge(event.originVertex(), event.quantity(), Long::sum);
            outputCount++;
        }
        Attribution attribution = outputCount == 0 ? Attribution.empty() : new Attribution(byOrigin);
        return new WindowOutput(windowStart, windowEnd, category, outputCount, attribution);
    }
}
