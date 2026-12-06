package com.example.scheduler;

import static com.example.scheduler.TestJob.job;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class GraphValidatorTest {

    @Test
    void acceptsValidDag() {
        assertDoesNotThrow(() -> GraphValidator.validate(List.of(
                job("fetch-a"), job("fetch-b"), job("merge", "fetch-a", "fetch-b"),
                job("publish", "merge"), job("lint"))));
    }

    @Test
    void acceptsEmptyCollection() {
        assertDoesNotThrow(() -> GraphValidator.validate(List.of()));
    }

    @Test
    void acceptsDependencyListedAfterTheJobThatNeedsIt() {
        assertDoesNotThrow(() -> GraphValidator.validate(List.of(job("b", "a"), job("a"))));
    }

    @Test
    void rejectsNullCollection() {
        assertThrows(NullPointerException.class, () -> GraphValidator.validate(null));
    }

    @Test
    void rejectsNullJob() {
        assertThrows(IllegalArgumentException.class, () -> GraphValidator.validate(Arrays.asList(job("a"), null)));
    }

    @Test
    void rejectsNullOrBlankId() {
        assertThrows(IllegalArgumentException.class,
                () -> GraphValidator.validate(List.of(new TestJob(null, Set.of(), ctx -> 1))));
        assertThrows(IllegalArgumentException.class,
                () -> GraphValidator.validate(List.of(new TestJob(" ", Set.of(), ctx -> 1))));
    }

    @Test
    void rejectsNullDependencySet() {
        assertThrows(IllegalArgumentException.class,
                () -> GraphValidator.validate(List.of(new TestJob("a", null, ctx -> 1))));
    }

    @Test
    void rejectsDuplicateIds() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> GraphValidator.validate(List.of(job("a"), job("a"))));
        assertTrue(e.getMessage().contains("duplicate"), e.getMessage());
    }

    @Test
    void rejectsUnknownDependency() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> GraphValidator.validate(List.of(job("a", "missing"))));
        assertTrue(e.getMessage().contains("missing"), e.getMessage());
    }

    @Test
    void rejectsSelfDependency() {
        assertThrows(IllegalArgumentException.class, () -> GraphValidator.validate(List.of(job("a", "a"))));
    }

    @Test
    void cycleMessageListsTheStuckJobsOnly() {
        // ok -> a -> b -> c -> a, and "tail" depends on the cycle.
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> GraphValidator.validate(List.of(
                job("ok"), job("a", "ok", "c"), job("b", "a"), job("c", "b"), job("tail", "c"))));
        assertEquals("dependency cycle among jobs [a, b, c, tail]", e.getMessage());
    }

    @Test
    void handlesLongChainWithoutStackOverflow() {
        List<Job> jobs = new ArrayList<>();
        jobs.add(job("j0"));
        for (int i = 1; i < 100_000; i++) {
            jobs.add(job("j" + i, "j" + (i - 1)));
        }
        assertDoesNotThrow(() -> GraphValidator.validate(jobs));
    }
}
