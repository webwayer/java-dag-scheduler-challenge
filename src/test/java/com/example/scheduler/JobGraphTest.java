package com.example.scheduler;

import static com.example.scheduler.TestJob.job;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class JobGraphTest {

    @Test
    void acceptsValidDag() {
        JobGraph graph = JobGraph.of(List.of(
                job("fetch-a"), job("fetch-b"), job("merge", "fetch-a", "fetch-b"),
                job("publish", "merge"), job("lint")));

        assertEquals(5, graph.size());
        assertEquals(Set.of("fetch-a", "fetch-b"), graph.dependenciesOf("merge"));
        assertEquals(List.of("merge"), graph.dependentsOf("fetch-a"));
    }

    @Test
    void acceptsEmptyGraph() {
        assertEquals(0, JobGraph.of(List.of()).size());
    }

    @Test
    void rejectsNullCollection() {
        assertThrows(NullPointerException.class, () -> JobGraph.of(null));
    }

    @Test
    void rejectsNullJob() {
        assertThrows(IllegalArgumentException.class, () -> JobGraph.of(Arrays.asList(job("a"), null)));
    }

    @Test
    void rejectsNullOrBlankId() {
        assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(new TestJob(null, Set.of(), c -> 1))));
        assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(new TestJob(" ", Set.of(), c -> 1))));
    }

    @Test
    void rejectsNullDependencySet() {
        assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(new TestJob("a", null, c -> 1))));
    }

    @Test
    void rejectsDuplicateIds() {
        var e = assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(job("a"), job("a"))));
        assertTrue(e.getMessage().contains("Duplicate"), e.getMessage());
    }

    @Test
    void rejectsUnknownDependency() {
        var e = assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(job("a", "missing"))));
        assertTrue(e.getMessage().contains("missing"), e.getMessage());
    }

    @Test
    void rejectsSelfDependency() {
        var e = assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(job("a", "a"))));
        assertTrue(e.getMessage().contains("a -> a"), e.getMessage());
    }

    @Test
    void reportsConcreteCycle() {
        // ok -> a -> b -> c -> a, plus "tail" which depends on the cycle but is not on it.
        var e = assertThrows(IllegalArgumentException.class, () -> JobGraph.of(List.of(
                job("ok"), job("a", "ok", "c"), job("b", "a"), job("c", "b"), job("tail", "c"))));
        assertTrue(e.getMessage().contains("a -> b -> c -> a"), e.getMessage());
    }

    @Test
    void handlesLongChainWithoutStackOverflow() {
        List<Job> jobs = new ArrayList<>();
        jobs.add(job("j0"));
        for (int i = 1; i < 100_000; i++) {
            jobs.add(job("j" + i, "j" + (i - 1)));
        }
        assertEquals(100_000, JobGraph.of(jobs).size());
    }

    @Test
    void snapshotsDependenciesOnce() {
        Set<String> deps = new HashSet<>(Set.of("a"));
        JobGraph graph = JobGraph.of(List.of(job("a"), new TestJob("b", deps, c -> 1)));
        deps.add("zzz"); // mutating the job's set after validation must not affect the graph
        assertEquals(Set.of("a"), graph.dependenciesOf("b"));
    }
}
