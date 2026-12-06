package com.example.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Random DAGs, random failures and concurrent cancel() calls, checked against invariants that must
 * hold for any interleaving. Seeds are fixed so a failure is reproducible.
 */
class RandomizedInvariantTest {

    private static final int EXECUTIONS_PER_SCHEDULER = 3;

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void invariantsHoldForRandomGraphs(long seed) throws Exception {
        Random random = new Random(seed);
        int parallelism = 1 + random.nextInt(4);
        AtomicInteger runningGlobally = new AtomicInteger();
        Queue<String> violations = new ConcurrentLinkedQueue<>();

        try (DagJobScheduler scheduler = new DagJobScheduler(parallelism)) {
            List<Scenario> scenarios = new ArrayList<>();
            for (int e = 0; e < EXECUTIONS_PER_SCHEDULER; e++) {
                Scenario scenario = new Scenario(random, parallelism, runningGlobally, violations);
                scenario.execution = scheduler.execute(scenario.jobs);
                scenarios.add(scenario);
            }
            // Cancel random jobs while the executions are running.
            for (Scenario scenario : scenarios) {
                for (int i = 0; i < 3; i++) {
                    Thread.sleep(random.nextInt(3));
                    scenario.execution.cancel(scenario.jobs.get(random.nextInt(scenario.jobs.size())).id());
                }
            }
            for (Scenario scenario : scenarios) {
                scenario.verify(scenario.execution.completion().get(20, TimeUnit.SECONDS));
            }
        }
        assertTrue(violations.isEmpty(), () -> "seed " + seed + ": " + violations);
    }

    private static final class Scenario {
        final List<Job> jobs = new ArrayList<>();
        final Map<String, Set<String>> deps = new ConcurrentHashMap<>();
        final Set<String> designatedToFail = new HashSet<>();
        final Set<String> bodyStarted = ConcurrentHashMap.newKeySet();
        final Set<String> bodyFinished = ConcurrentHashMap.newKeySet();
        Execution execution;

        Scenario(Random random, int parallelism, AtomicInteger runningGlobally, Queue<String> violations) {
            int size = 20 + random.nextInt(60);
            for (int i = 0; i < size; i++) {
                String id = "j" + i;
                Set<String> jobDeps = new HashSet<>();
                for (int d = 0; d < i; d++) {
                    if (random.nextInt(10) == 0) {
                        jobDeps.add("j" + d);
                    }
                }
                deps.put(id, jobDeps);
                boolean fail = random.nextInt(10) == 0;
                if (fail) {
                    designatedToFail.add(id);
                }
                int sleepMillis = random.nextInt(3);
                jobs.add(new TestJob(id, jobDeps, ctx -> {
                    bodyStarted.add(id);
                    int now = runningGlobally.incrementAndGet();
                    try {
                        if (now > parallelism) {
                            violations.add(now + " jobs running with parallelism " + parallelism);
                        }
                        for (String dep : jobDeps) {
                            if (!bodyFinished.contains(dep)) {
                                violations.add(id + " started before dependency " + dep + " finished");
                            }
                            if (!dep.equals(ctx.resultOf(dep))) {
                                violations.add(id + " got wrong result for " + dep);
                            }
                        }
                        Thread.sleep(sleepMillis);
                        if (fail) {
                            throw new RuntimeException("planned failure of " + id);
                        }
                        return id;
                    } finally {
                        runningGlobally.decrementAndGet();
                        bodyFinished.add(id);
                    }
                }));
            }
        }

        void verify(Map<String, JobResult> results) {
            assertEquals(jobs.size(), results.size());
            for (Job job : jobs) {
                String id = job.id();
                JobResult result = results.get(id);
                assertNotNull(result, id);
                assertTrue(result.status() != JobStatus.PENDING && result.status() != JobStatus.RUNNING, id);
                assertEquals(result.status(), execution.status(id), id);

                boolean allDepsSucceeded = deps.get(id).stream()
                        .allMatch(d -> results.get(d).status() == JobStatus.SUCCEEDED);
                switch (result.status()) {
                    case SUCCEEDED -> {
                        assertTrue(allDepsSucceeded, id);
                        assertEquals(id, result.value(), id);
                        assertTrue(bodyFinished.contains(id), id);
                    }
                    case FAILED -> {
                        assertTrue(designatedToFail.contains(id), id);
                        assertNotNull(result.error(), id);
                    }
                    case SKIPPED -> {
                        assertTrue(!allDepsSucceeded, id + " skipped although all deps succeeded");
                        assertTrue(!bodyStarted.contains(id), id + " skipped but its body ran");
                    }
                    case CANCELLED -> { /* may or may not have started */ }
                    default -> throw new AssertionError(id + " not terminal");
                }
            }
        }
    }
}
