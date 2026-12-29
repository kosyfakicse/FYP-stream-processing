package com.fyp.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class ConfigLoaderTest {

    @Test
    void loadsTheWholeTreeFromTheClasspath() {
        AppConfig config = ConfigLoader.load("config-test.yaml");

        assertThat(config.datasets().targetDataset()).isEqualTo("nexmark");
        assertThat(config.pipeline().pipelineConfig()).isEqualTo("3");
        assertThat(config.pipeline().kind()).isEqualTo(PipelineKind.NEXMARK);
        assertThat(config.pipeline().flink().parallelism()).isEqualTo(3);
        assertThat(config.pipeline().windowSizeSeconds()).isEqualTo(15);
        assertThat(config.pipeline().stateTickSeconds()).isEqualTo(5);
        assertThat(config.pipeline().interactionTickSeconds()).isEqualTo(3);
        assertThat(config.pipeline().batchSize()).isEqualTo(7);
        assertThat(config.pipeline().duckdbFile()).isEqualTo("data/test.duckdb");
        assertThat(config.application().uploadsDir()).isEqualTo("data/uploads");
        assertThat(config.application().uploadTtlDays()).isEqualTo(14);
    }

    @Test
    void ignoresKeysItDoesNotModelYet() {
        assertThat(ConfigLoader.load("config-test.yaml").pipeline().batchSize()).isEqualTo(7);
    }

    @Test
    void resolvesTheTargetDatasetToItsFile() {
        AppConfig config = ConfigLoader.load();

        DatasetEntry entry = config.datasets().resolveTarget();

        assertThat(entry.file()).endsWith("demo.csv");
        assertThat(entry.description()).isNotBlank();
    }

    /**
     * The shape belongs to the run, not to the dataset entry: the shipped selector chooses one
     * pipeline for whichever target is configured. The other spellings a selector accepts are
     * covered in {@link PipelineKindTest}.
     */
    @Test
    void selectsTheShapeFromThePipelineBlock() {
        assertThat(ConfigLoader.load().pipeline().kind()).isEqualTo(PipelineKind.DEMO);
    }

    /**
     * The two words `run.bat job` may pass: a datasets entry and a pipeline definition. Everything
     * else keeps its configured value, and the file the API reads is untouched.
     */
    @Test
    void appliesCommandLineSelectionsToACopy() {
        AppConfig config = ConfigLoader.load();

        AppConfig overridden = config.withSelections("nexmark", "3");

        assertThat(overridden.datasets().targetDataset()).isEqualTo("nexmark");
        assertThat(overridden.pipeline().pipelineConfig()).isEqualTo("3");
        assertThat(overridden.pipeline().kind()).isEqualTo(PipelineKind.NEXMARK);
        assertThat(overridden.pipeline().batchSize()).isEqualTo(config.pipeline().batchSize());
        assertThat(config.datasets().targetDataset()).isEqualTo("demo");
        assertThat(config.pipeline().pipelineConfig()).isEqualTo("1");
    }

    @Test
    void blankSelectionsKeepTheConfiguredValues() {
        AppConfig config = ConfigLoader.load();

        AppConfig unchanged = config.withSelections("", "");

        assertThat(unchanged.datasets()).isSameAs(config.datasets());
        assertThat(unchanged.pipeline()).isSameAs(config.pipeline());
        assertThat(unchanged.application()).isSameAs(config.application());
    }

    /**
     * A misspelled key under {@code datasets:} binds to null and fails much later, when a run asks the
     * missing entry for its file -- so the declared datasets are pinned here, where the failure names
     * config.yaml. {@code demo_post} is the companion feed kind 1 reads beside its target, not a target
     * itself, so it is resolved through its own accessor.
     */
    @Test
    void shipsTheDeclaredDatasetEntries() {
        DatasetConfig config = ConfigLoader.load().datasets();

        assertThat(config.demo()).isNotNull();
        assertThat(config.demoPost()).isNotNull();
        assertThat(config.demoPost().windowSizeSeconds()).isNull();
        assertThat(config.twitterX()).isNotNull();
        assertThat(config.nexmark()).isNotNull();
    }

    @Test
    void resolvesTheDemoPostCompanionToItsFile() {
        DatasetConfig config = ConfigLoader.load().datasets();

        assertThat(config.resolveDemoPost().file()).endsWith("demo_post.csv");
    }

    /** A target with a missing companion file fails the run, not the config load, naming the entry. */
    @Test
    void failsWhenTheDemoPostCompanionHasNoFile() {
        DatasetConfig config = new DatasetConfig("demo",
                new DatasetEntry("tweets", "data/raw/demo.csv", null), null, null, null, null);

        assertThatThrownBy(config::resolveDemoPost)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Dataset config not found: demo_post");
    }

    /**
     * The keys {@code ApiApplication} needs at startup, checked against the shipped file rather than
     * the test one: a missing {@code uploads_dir} binds to null and the context dies in
     * {@code Path.of(null)}, which is not an obvious failure to read from the other end.
     */
    @Test
    void shipsAnUploadsDirectoryAndKeepsUploadsForever() {
        ApplicationConfig config = ConfigLoader.load().application();

        assertThat(config.uploadsDir()).isNotBlank();
        assertThat(config.uploadTtlDays()).isZero();
    }

    @Test
    void acceptsHyphenatedTargetNamesLikePythonDid() {
        DatasetConfig config = new DatasetConfig("twitter-x",
                null, null, new DatasetEntry("X", "data/raw/twitter-posts.csv", null), null, null);

        assertThat(config.resolveTarget().file()).isEqualTo("data/raw/twitter-posts.csv");
    }

    @Test
    void failsWhenTheTargetDatasetHasNoFile() {
        DatasetConfig config = new DatasetConfig("nexmark", null, null, null, null,
                new DatasetEntry("Nexmark benchmark (future)", null, null));

        assertThatThrownBy(config::resolveTarget)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Dataset file path not set: nexmark");
    }

    @Test
    void failsWhenTheTargetDatasetIsUnknown() {
        DatasetConfig config = new DatasetConfig("stock-prices", null, null, null, null, null);

        assertThatThrownBy(config::resolveTarget)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Dataset config not found: stock-prices");
    }

    @Test
    void failsLoudlyWhenTheResourceIsMissing() {
        assertThatThrownBy(() -> ConfigLoader.load("no-such-config.yaml"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-such-config.yaml");
    }

    /**
     * The check runs on the way out of the loader, so the job and {@code POST /runs} cannot disagree
     * about it. Seven seconds straddles two 60-second windows, and the tick rows would add up to more
     * than the window reports without anything in the data naming the cause.
     */
    @Test
    void rejectsATickThatStraddlesTheWindow() {
        assertThatThrownBy(() -> ConfigLoader.load("config-straddling-tick.yaml"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("state_tick_seconds = 7")
                .hasMessageContaining("window_size_seconds = 60");
    }

    /**
     * A config written before the ticks existed binds them to 0 rather than failing to parse, so the
     * message has to name the key that went missing instead of reporting a divisibility oddity.
     */
    @Test
    void namesTheKeyWhenATickWasLeftOut() {
        assertThatThrownBy(() -> new PipelineConfig("1", new FlinkConfig(1), 60, 0, 60, 100,
                "data/x.duckdb").validateTicks())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("state_tick_seconds must be positive, is 0");
    }

    @Test
    void shipsTicksThatDivideEveryConfiguredWindow() {
        AppConfig config = ConfigLoader.load();
        PipelineConfig pipeline = config.pipeline();

        assertThat(pipeline.windowSizeSeconds() % pipeline.stateTickSeconds()).isZero();
        assertThat(pipeline.windowSizeSeconds() % pipeline.interactionTickSeconds()).isZero();
        assertThat(config.datasets().demo().windowSizeSeconds() % pipeline.stateTickSeconds())
                .isZero();
        assertThat(config.datasets().demo().windowSizeSeconds() % pipeline.interactionTickSeconds())
                .isZero();
        assertThat(config.datasets().twitterX().windowSizeSeconds() % pipeline.stateTickSeconds())
                .isZero();
        assertThat(config.datasets().twitterX().windowSizeSeconds() % pipeline.interactionTickSeconds())
                .isZero();
    }

    /**
     * The window follows the data: the target entry's override wins, and switching the target on the
     * command line switches the window with it.
     */
    @Test
    void prefersTheTargetEntriesWindowOverThePipelineFallback() {
        AppConfig config = ConfigLoader.load();

        assertThat(config.datasets().demo().windowSizeSeconds()).isEqualTo(60);
        assertThat(config.datasets().twitterX().windowSizeSeconds()).isEqualTo(604_800);
        assertThat(config.windowSizeSeconds()).isEqualTo(60);
        assertThat(config.withSelections("twitter_x", "").windowSizeSeconds()).isEqualTo(604_800);
    }

    /** An entry that sets no window uses the pipeline value, which is the only window an upload has. */
    @Test
    void fallsBackToThePipelineWindowWhenTheEntrySetsNone() {
        AppConfig config = new AppConfig(
                new DatasetConfig("demo",
                        new DatasetEntry("tweets", "data/raw/demo.csv", null),
                        new DatasetEntry("posts", "data/raw/demo_post.csv", null), null, null, null),
                new PipelineConfig("1", new FlinkConfig(1), 45, 15, 15, 100, "data/x.duckdb"),
                new ApplicationConfig("data/uploads", 0));

        assertThat(config.windowSizeSeconds()).isEqualTo(45);
    }

    /** A tick that divides the fallback can still straddle an entry's own window, so that is checked too. */
    @Test
    void rejectsATickThatStraddlesADatasetEntrysWindow() {
        assertThatThrownBy(() -> ConfigLoader.load("config-straddling-dataset-window.yaml"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("state_tick_seconds = 5")
                .hasMessageContaining("window_size_seconds of dataset entry 'demo' = 16");
    }

    @Test
    void serialisesTheConfigSnapshotWithSnakeCaseKeys() {
        String json = ConfigLoader.toJson(ConfigLoader.load());

        assertThat(json)
                .contains("\"target_dataset\":\"demo\"")
                .contains("\"pipeline_config\":\"1\"")
                .contains("\"window_size_seconds\"")
                .contains("\"batch_size\"")
                .doesNotContain("targetDataset");
    }
}
