package com.fyp.model;

import java.io.Serializable;

/**
 * The run id and the two vertex ids the sink names on every row it writes: the window that fired and
 * the sink it fired into.
 *
 * <p>A record of ids rather than the {@code ProvenanceGraph} itself: the graph is a builder that mints
 * the next name on every call, and shipping that into a job would put mutable state on the wire. The
 * feed, source and map ids do not travel here: each definition hands them straight to the recorders it
 * builds, and the kind-1 demo has two sets of them ({@code K1/S1/M1} and {@code K2/S2/M2}) converging
 * on one window.
 *
 * <p>Serialisable because it travels inside {@code DuckDbSink} to every task that runs it.
 */
public record RunVertices(String runId, String windowVertex, String sinkVertex)
        implements Serializable {

    private static final long serialVersionUID = 1L;
}
