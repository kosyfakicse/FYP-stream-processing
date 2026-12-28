package com.fyp.pipeline.flink;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fyp.model.TwitterXPost;
import com.fyp.model.UnifiedEvent;

/**
 * Turns one X post into one event per hashtag, read from the dump's {@code hashtags} column.
 *
 * <p>The column is a JSON array string such as {@code ["gaza","AI"]}; the literal {@code null}
 * (767 of the 1000 sample rows) emits nothing, exactly like a tweet that named no hashtag in kind 1.
 * Tags are upper-cased to stay in the same category domain as {@link HashtagExtractor}, and repeats
 * inside one array stay repeated for the same reason.
 *
 * <p>The description column is deliberately not consulted: it also carries hashtags, but the column
 * is the dump's own structured answer, and mixing the two sources would make a category's count
 * depend on which extraction found it first.
 *
 * <p>Each event carries the map vertex id this extractor was built for as its origin
 * ({@code M1} on kind 2), the same way {@link HashtagExtractor} does for the kind-1 feeds.
 */
public final class HashtagColumnExtractor implements FlatMapFunction<TwitterXPost, UnifiedEvent> {

    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };

    /** The map vertex these events come from, normally {@code M1}. */
    private final String originVertex;

    public HashtagColumnExtractor(String originVertex) {
        this.originVertex = originVertex;
    }

    @Override
    public void flatMap(TwitterXPost post, Collector<UnifiedEvent> out) {
        for (String category : extractCategories(post.hashtags())) {
            out.collect(UnifiedEvent.of(originVertex, post.contributor(), category, post.timestamp()));
        }
    }

    /** The tags in one {@code hashtags} column value, upper-cased, in array order. */
    public static List<String> extractCategories(String hashtags) {
        if (hashtags == null || hashtags.isBlank() || "null".equalsIgnoreCase(hashtags.trim())) {
            return List.of();
        }
        List<String> tags;
        try {
            tags = MAPPER.readValue(hashtags, STRING_LIST);
        } catch (IOException e) {
            throw new IllegalStateException("hashtags column is not a JSON array of strings: " + hashtags, e);
        }
        List<String> categories = new ArrayList<>(tags.size());
        for (String tag : tags) {
            if (tag != null && !tag.isBlank()) {
                categories.add(tag.trim().toUpperCase(Locale.ROOT));
            }
        }
        return categories;
    }
}
