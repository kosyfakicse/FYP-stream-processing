package com.fyp.pipeline.loader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import com.fyp.model.TwitterXPost;

/**
 * Reads the Twitter/X dump into {@link TwitterXPost} rows, oldest first.
 *
 * <p>{@link CsvDatasetLoader} splits lines on commas and cannot read this file: it is real CSV --
 * every field quoted, 386 fields of the sample carrying embedded newlines, 439 descriptions carrying
 * commas, inner quotes doubled -- and the exporter added one extra literal quote pair around
 * {@code date_posted} on every row (and around 4 descriptions and 1 biography, which are not read
 * here). One layer of quotes is CSV's and is consumed by the parser; the other is stripped by
 * {@link #unquote}.
 *
 * <p>The sample is not in time order (491 adjacent pairs out of order), and the pipeline assigns
 * monotonous watermarks, so sorting belongs to reading rather than to a later step.
 *
 * <p>Only {@code user_posted}, {@code date_posted} and {@code hashtags} are projected, which is the
 * whole of what the kind-2 map operator takes out of a row. The other 22 columns are still parsed,
 * because a record boundary is only visible to a parser that understands quotes and newlines.
 */
public final class TwitterXDatasetLoader {

    private static final String USER_COLUMN = "user_posted";
    private static final String DATE_COLUMN = "date_posted";
    private static final String HASHTAGS_COLUMN = "hashtags";

    private final Path csvPath;

    public TwitterXDatasetLoader(Path csvPath) {
        this.csvPath = csvPath;
    }

    public List<TwitterXPost> readAll() {
        if (!Files.isRegularFile(csvPath)) {
            throw new IllegalStateException("Dataset not found: " + csvPath.toAbsolutePath().normalize());
        }
        String content;
        try {
            content = Files.readString(csvPath, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read dataset: " + csvPath, e);
        }

        List<List<String>> records = parseRecords(content);
        if (records.isEmpty()) {
            throw new DatasetFormatException("Dataset is empty: " + csvPath);
        }
        List<String> header = records.get(0);
        int userIndex = header.indexOf(USER_COLUMN);
        int dateIndex = header.indexOf(DATE_COLUMN);
        int hashtagsIndex = header.indexOf(HASHTAGS_COLUMN);
        if (userIndex < 0 || dateIndex < 0 || hashtagsIndex < 0) {
            throw new DatasetFormatException("Expected a header with " + USER_COLUMN + ", " + DATE_COLUMN
                    + " and " + HASHTAGS_COLUMN + " but found: " + String.join(",", header));
        }

        List<TwitterXPost> posts = new ArrayList<>(records.size() - 1);
        for (int i = 1; i < records.size(); i++) {
            List<String> row = records.get(i);
            if (row.size() != header.size()) {
                throw new DatasetFormatException("Expected " + header.size() + " columns at record " + i
                        + " but got " + row.size() + ": " + String.join(",", row));
            }
            posts.add(new TwitterXPost(unquote(row.get(userIndex)),
                    unquote(row.get(hashtagsIndex)),
                    parseTimestamp(unquote(row.get(dateIndex)), i)));
        }
        posts.sort(Comparator.comparingLong(TwitterXPost::timestamp));
        return posts;
    }

    private static long parseTimestamp(String value, int recordNumber) {
        try {
            return Instant.parse(value).toEpochMilli();
        } catch (DateTimeParseException e) {
            throw new DatasetFormatException("date_posted is not an ISO-8601 instant at record "
                    + recordNumber + ": " + value, e);
        }
    }

    /** The exporter wrapped some values in a literal extra quote pair; CSV owns one layer, this is the other. */
    private static String unquote(String value) {
        String trimmed = value.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed;
    }

    /**
     * RFC 4180 with the parts this file exercises: quoted fields, doubled quotes inside them, commas
     * and newlines inside them, and CRLF tolerated as a line ending. Records of one empty field --
     * what a trailing newline leaves behind -- are dropped.
     */
    static List<List<String>> parseRecords(String content) {
        List<List<String>> records = new ArrayList<>();
        List<String> record = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < content.length(); i++) {
            char c = content.charAt(i);
            if (inQuotes) {
                if (c == '"' && i + 1 < content.length() && content.charAt(i + 1) == '"') {
                    field.append('"');
                    i++;
                } else if (c == '"') {
                    inQuotes = false;
                } else {
                    field.append(c);
                }
            } else if (c == '"') {
                inQuotes = true;
            } else if (c == ',') {
                record.add(field.toString());
                field.setLength(0);
            } else if (c == '\n') {
                record.add(field.toString());
                field.setLength(0);
                records.add(record);
                record = new ArrayList<>();
            } else if (c != '\r') {
                field.append(c);
            }
        }
        if (field.length() > 0 || !record.isEmpty()) {
            record.add(field.toString());
            records.add(record);
        }
        records.removeIf(row -> row.size() == 1 && row.get(0).isEmpty());
        return records;
    }
}
