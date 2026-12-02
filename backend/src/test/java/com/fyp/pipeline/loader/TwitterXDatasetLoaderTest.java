package com.fyp.pipeline.loader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fyp.model.TwitterXPost;

class TwitterXDatasetLoaderTest {

    @TempDir
    Path tempDir;

    /**
     * The real file's three traps at once: columns in a different order than the loader expects, the
     * exporter's extra literal quote pair around the date, and rows older than the one before them.
     */
    @Test
    void projectsByNameUnquotesAndSortsByDate() throws IOException {
        Path csv = write("id,name,user_posted,date_posted,hashtags\n"
                + "\"2\",\"Later\",\"user_b\",\"\"\"2024-05-30T00:00:01.000Z\"\"\",\"[\"\"python\"\"]\"\n"
                + "\"1\",\"Earlier\",\"user_a\",\"2024-05-29T06:30:33.000Z\",\"null\"\n");

        List<TwitterXPost> posts = new TwitterXDatasetLoader(csv).readAll();

        assertThat(posts).containsExactly(
                new TwitterXPost("user_a", "null",
                        Instant.parse("2024-05-29T06:30:33.000Z").toEpochMilli()),
                new TwitterXPost("user_b", "[\"python\"]",
                        Instant.parse("2024-05-30T00:00:01.000Z").toEpochMilli()));
    }

    /** Commas, doubled quotes and newlines inside a quoted field must not split the record. */
    @Test
    void keepsOneRecordPerRowWhenFieldsCarryCommasQuotesAndNewlines() throws IOException {
        Path csv = write("id,user_posted,date_posted,hashtags,description\n"
                + "\"1\",\"user_a\",\"2024-05-29T06:30:33.000Z\",\"[\"\"gaza\"\",\"\"AI\"\"]\","
                + "\"hello, \"\"world\"\"\nsecond line\"\n"
                + "\"2\",\"user_b\",\"2024-05-29T07:00:00.000Z\",\"null\",\"plain\"\n");

        List<TwitterXPost> posts = new TwitterXDatasetLoader(csv).readAll();

        assertThat(posts).hasSize(2);
        assertThat(posts.get(0).contributor()).isEqualTo("user_a");
        assertThat(posts.get(0).hashtags()).isEqualTo("[\"gaza\",\"AI\"]");
        assertThat(posts.get(1).contributor()).isEqualTo("user_b");
    }

    @Test
    void ignoresBlankLinesAtTheEnd() throws IOException {
        Path csv = write("id,user_posted,date_posted,hashtags\n"
                + "\"1\",\"user_a\",\"2024-05-29T06:30:33.000Z\",\"null\"\n\n\n");

        assertThat(new TwitterXDatasetLoader(csv).readAll()).hasSize(1);
    }

    @Test
    void failsLoudlyWhenACountedColumnIsMissing() throws IOException {
        Path csv = write("id,user_posted,date_posted\n\"1\",\"user_a\",\"2024-05-29T06:30:33.000Z\"\n");

        assertThatThrownBy(() -> new TwitterXDatasetLoader(csv).readAll())
                .isInstanceOf(DatasetFormatException.class)
                .hasMessageContaining("Expected a header with user_posted")
                .hasMessageContaining("hashtags");
    }

    @Test
    void reportsTheRecordNumberOfADateItCannotParse() throws IOException {
        Path csv = write("id,user_posted,date_posted,hashtags\n\"1\",\"user_a\",\"yesterday\",\"null\"\n");

        assertThatThrownBy(() -> new TwitterXDatasetLoader(csv).readAll())
                .isInstanceOf(DatasetFormatException.class)
                .hasMessageContaining("record 1")
                .hasMessageContaining("yesterday");
    }

    @Test
    void failsLoudlyWhenTheFileIsMissing() {
        Path missing = tempDir.resolve("nope.csv");

        assertThatThrownBy(() -> new TwitterXDatasetLoader(missing).readAll())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Dataset not found");
    }

    private Path write(String content) throws IOException {
        Path csv = tempDir.resolve("twitter-posts.csv");
        Files.writeString(csv, content, StandardCharsets.UTF_8);
        return csv;
    }
}
