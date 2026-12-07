package com.example.scheduler;

import static com.example.scheduler.JobStatus.FAILED;
import static com.example.scheduler.JobStatus.SKIPPED;
import static com.example.scheduler.JobStatus.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Fixed graphs with fixed failing jobs, several executions sharing one pool. Each run must end with
 * exactly the statuses the rules predict, and while the jobs run, the rules must hold: the global
 * parallelism limit, dependency order, and {@code resultOf} values.
 *
 * <p>Nothing is random and the expected outcome does not depend on timing: it follows from the
 * graph and the failing jobs alone. Cancellation is not part of these scenarios; each of its rules
 * has its own test in {@link DagJobSchedulerTest}.
 */
class ScenarioTest {

    // Shapes of graphs: index of a job -> indexes of its dependencies (always smaller, so no cycles).
    private static final IntFunction<int[]> INDEPENDENT = i -> new int[0];
    private static final IntFunction<int[]> CHAIN = i -> i == 0 ? new int[0] : new int[] {i - 1};
    /** Root j(2k) with one child j(2k+1). */
    private static final IntFunction<int[]> PAIRS = i -> i % 2 == 0 ? new int[0] : new int[] {i - 1};
    /** Binary-tree parent plus the job three places back, so branches merge. */
    private static final IntFunction<int[]> TREE = i -> i == 0 ? new int[0]
            : i < 3 ? new int[] {(i - 1) / 2} : new int[] {(i - 1) / 2, i - 3};

    /** Layers of {@code width} jobs; each job depends on two neighbours in the layer above. */
    private static IntFunction<int[]> layers(int width) {
        return i -> {
            if (i < width) {
                return new int[0];
            }
            int above = (i / width - 1) * width;
            int k = i % width;
            return new int[] {above + k, above + (k + 1) % width};
        };
    }

    /** j0, then j1..j(size-3) all after j0, then one job after all of them, then one more. */
    private static IntFunction<int[]> fanOutFanIn(int size) {
        int join = size - 2;
        return i -> i == 0 ? new int[0]
                : i < join ? new int[] {0}
                : i == join ? IntStream.range(1, join).toArray()
                : new int[] {join};
    }

    static Stream<Scenario> scenarios() {
        return Stream.of(
                new Scenario("independent jobs, three executions share 3 threads", 3, List.of(
                        graph(12, INDEPENDENT).failing(3, 8),
                        graph(12, INDEPENDENT),
                        graph(6, INDEPENDENT).failing(0))),
                new Scenario("chains, one failing in the middle", 2, List.of(
                        graph(40, CHAIN).failing(25),
                        graph(40, CHAIN))),
                new Scenario("layered diamonds", 4, List.of(
                        graph(24, layers(4)).failing(9),
                        graph(24, layers(4)).failing(1, 18))),
                new Scenario("merging tree on a single thread", 1, List.of(
                        graph(60, TREE).failing(7, 12),
                        graph(60, TREE).failing(1))),
                new Scenario("fan-out and fan-in, more threads than ready jobs", 8, List.of(
                        graph(22, fanOutFanIn(22)).failing(7),
                        graph(22, fanOutFanIn(22)))),
                new Scenario("many roots with short branches", 2, List.of(
                        graph(20, PAIRS).failing(0, 5, 8),
                        graph(20, PAIRS))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Timeout(value = 60, unit = TimeUnit.SECONDS) // only so that a deadlock fails instead of hanging
    void endsExactlyAsTheRulesPredict(Scenario scenario) throws Exception {
        AtomicInteger runningGlobally = new AtomicInteger();
        Queue<String> violations = new ConcurrentLinkedQueue<>();

        try (DagJobScheduler scheduler = new DagJobScheduler(scenario.parallelism())) {
            List<Run> runs = new ArrayList<>();
            for (Graph graph : scenario.graphs()) {
                runs.add(new Run(graph, scheduler, runningGlobally, scenario.parallelism(), violations));
            }
            for (Run run : runs) {
                run.verify();
            }
        }
        assertTrue(violations.isEmpty(), violations::toString);
    }

    // ------------------------------------------------------------------ scenario description

    record Scenario(String name, int parallelism, List<Graph> graphs) {
        @Override
        public String toString() {
            return name;
        }
    }

    record Graph(int size, IntFunction<int[]> shape, Set<Integer> failures) {
        Graph failing(Integer... indexes) {
            return new Graph(size, shape, Set.of(indexes));
        }

        Set<String> depsOf(int index) {
            return Arrays.stream(shape.apply(index)).mapToObj(ScenarioTest::id).collect(Collectors.toSet());
        }

        /**
         * The rules, single-threaded: walk the jobs in index order (dependencies always come first).
         * A job whose dependencies all succeeded runs and fails or succeeds; any other is SKIPPED.
         */
        Map<String, JobStatus> expectedStatuses() {
            Map<String, JobStatus> status = new LinkedHashMap<>();
            for (int i = 0; i < size; i++) {
                boolean depsSucceeded = depsOf(i).stream().allMatch(d -> status.get(d) == SUCCEEDED);
                status.put(id(i), !depsSucceeded ? SKIPPED : failures.contains(i) ? FAILED : SUCCEEDED);
            }
            return status;
        }
    }

    private static Graph graph(int size, IntFunction<int[]> shape) {
        return new Graph(size, shape, Set.of());
    }

    private static String id(int index) {
        return "j" + index;
    }

    // ------------------------------------------------------------------ one execution

    /** One graph started on the scheduler, with jobs that check the rules while they run. */
    private static final class Run {
        final Graph graph;
        final Set<String> bodyStarted = ConcurrentHashMap.newKeySet();
        final Set<String> bodyFinished = ConcurrentHashMap.newKeySet();
        final Execution execution;

        Run(Graph graph, JobScheduler scheduler, AtomicInteger runningGlobally, int parallelism,
                Queue<String> violations) {
            this.graph = graph;
            List<Job> jobs = new ArrayList<>();
            for (int i = 0; i < graph.size(); i++) {
                String id = id(i);
                Set<String> deps = graph.depsOf(i);
                boolean fails = graph.failures().contains(i);
                jobs.add(new TestJob(id, deps, ctx -> {
                    bodyStarted.add(id);
                    int now = runningGlobally.incrementAndGet();
                    try {
                        if (now > parallelism) {
                            violations.add(now + " jobs running with parallelism " + parallelism);
                        }
                        for (String dep : deps) {
                            if (!bodyFinished.contains(dep)) {
                                violations.add(id + " started before dependency " + dep + " finished");
                            }
                            if (!dep.equals(ctx.resultOf(dep))) {
                                violations.add(id + " got a wrong result for " + dep);
                            }
                        }
                        if (fails) {
                            throw new IllegalStateException("planned failure of " + id);
                        }
                        return id;
                    } finally {
                        runningGlobally.decrementAndGet();
                        bodyFinished.add(id);
                    }
                }));
            }
            this.execution = scheduler.execute(jobs);
        }

        void verify() throws Exception {
            Map<String, JobResult> results = execution.completion().get();

            Map<String, JobStatus> actual = new LinkedHashMap<>();
            results.forEach((id, result) -> actual.put(id, result.status()));
            assertEquals(graph.expectedStatuses(), actual);

            for (JobResult result : results.values()) {
                String id = result.jobId();
                switch (result.status()) {
                    case SUCCEEDED -> assertEquals(id, result.value(), id);
                    case FAILED -> assertEquals("planned failure of " + id, result.error().getMessage());
                    case SKIPPED -> assertFalse(bodyStarted.contains(id), id + " was skipped but its code ran");
                    default -> throw new AssertionError(id + " ended " + result.status());
                }
            }
        }
    }
}
