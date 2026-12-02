package com.fyp.pipeline.flink;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;

import com.fyp.model.TwitterXPost;

/**
 * Reads the event time off a {@link TwitterXPost}, which the loader took from {@code date_posted}.
 *
 * <p>Assigned on the source stream, before {@link HashtagColumnExtractor}, so every observer branch
 * knows which interval an element belongs to -- including the source box, which counts posts that
 * carry no hashtag and would otherwise fall out of the job unmeasured.
 */
public final class TwitterXTimestampAssigner implements SerializableTimestampAssigner<TwitterXPost> {

    private static final long serialVersionUID = 1L;

    @Override
    public long extractTimestamp(TwitterXPost post, long recordTimestamp) {
        return post.timestamp();
    }
}
