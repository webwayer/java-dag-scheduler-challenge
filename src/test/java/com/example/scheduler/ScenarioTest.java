package com.example.scheduler;

import static com.example.scheduler.JobStatus.CANCELLED;
import static com.example.scheduler.JobStatus.FAILED;
import static com.example.scheduler.JobStatus.PENDING;
import static com.example.scheduler.JobStatus.SKIPPED;
import static com.example.scheduler.JobStatus.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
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
 * Fixed graphs with fixed failures and cancels, several executions sharing one pool. Each run must
 * end with exactly the statuses a small single-threaded model of the rules predicts.
 *
 * <p>Nothing is random and no outcome depends on timing:
 * <ul>
 *   <li>Every root job waits at a gate. The test opens it only after all cancels, so while
 *       cancelling, no job has finished and every non-root job is surely PENDING.</li>
 *   <li>A cancelled root may be RUNNING (waiting at the gate) or still queued, depending on how
 *       far the pool got. Either way cancel() returns true and the root ends CANCELLED with every
 *       job below it SKIPPED. The only thing that would differ is cancelling a job below a root
 *       that was cancelled before, so the model rejects such a scenario.</li>
 * </ul>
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
                        graph(12, INDEPENDENT).failing(3, 8).cancelling(5, 10),
                        graph(12, INDEPENDENT),
                        graph(6, INDEPENDENT).failing(0))),
                new Scenario("chains: a failure, cancels in both orders", 2, List.of(
                        graph(40, CHAIN).failing(25),
                        graph(40, CHAIN).cancelling(10).failing(30),
                        graph(40, CHAIN).cancelling(39, 20),
                        graph(40, CHAIN).cancelling(20, 39))),
                new Scenario("layered diamonds", 4, List.of(
                        graph(24, layers(4)).failing(9).cancelling(18),
                        graph(24, layers(4)).cancelling(6, 7))),
                new Scenario("merging tree on a single thread", 1, List.of(
                        graph(60, TREE).failing(7).cancelling(12, 5),
                        graph(60, TREE).failing(1))),
                new Scenario("fan-out and fan-in, more threads than ready jobs", 8, List.of(
                        graph(22, fanOutFanIn(22)).failing(7),
                        graph(22, fanOutFanIn(22)))),
                new Scenario("roots cancelled while running or still queued", 2, List.of(
                        graph(20, PAIRS).cancelling(0, 2, 8).failing(5),
                        graph(20, PAIRS).cancelling(19, 18))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Timeout(value = 60, unit = TimeUnit.SECONDS) // only so that a deadlock fails instead of hanging
    void endsExactlyAsTheModelPredicts(Scenario scenario) throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger runningGlobally = new AtomicInteger();
        Queue<String> violations = new ConcurrentLinkedQueue<>();

        try (DagJobScheduler scheduler = new DagJobScheduler(scenario.parallelism())) {
            List<Run> runs = new ArrayList<>();
            try {
                for (Graph graph : scenario.graphs()) {
                    Run run = new Run(graph, gate, runningGlobally, scenario.parallelism(), violations);
                    run.execution = scheduler.execute(run.jobs);
                    runs.add(run);
                }
                for (Run run : runs) {
                    for (int index : run.graph.cancels()) {
                        String id = id(index);
                        boolean expected = run.model.cancel(id);
                        assertEquals(expected, run.execution.cancel(id), "cancel(" + id + ")");
                    }
                }
            } finally {
                gate.countDown(); // also on failure, so close() does not wait for gated jobs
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

    record Graph(int size, IntFunction<int[]> shape, Set<Integer> failures, List<Integer> cancels) {
        Graph failing(Integer... indexes) {
            return new Graph(size, shape, Set.of(indexes), cancels);
        }

        Graph cancelling(Integer... indexes) {
            return new Graph(size, shape, failures, List.of(indexes));
        }

        Set<String> depsOf(int index) {
            return Arrays.stream(shape.apply(index)).mapToObj(ScenarioTest::id)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }
    }

    private static Graph graph(int size, IntFunction<int[]> shape) {
        return new Graph(size, shape, Set.of(), List.of());
    }

    private static String id(int index) {
        return "j" + index;
    }

    // ------------------------------------------------------------------ one execution

    private static final class Run {
        final Graph graph;
        final Model model;
        final List<Job> jobs = new ArrayList<>();
        final Set<String> bodyStarted = ConcurrentHashMap.newKeySet();
        final Set<String> bodyFinished = ConcurrentHashMap.newKeySet();
        Execution execution;

        Run(Graph graph, CountDownLatch gate, AtomicInteger runningGlobally, int parallelism,
                Queue<String> violations) {
            this.graph = graph;
            this.model = new Model(graph);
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
                        if (deps.isEmpty()) {
                            gate.await(); // a cancel while waiting here interrupts it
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
        }

        void verify() throws Exception {
            Map<String, JobResult> results = execution.completion().get();

            Map<String, JobStatus> actual = new LinkedHashMap<>();
            results.forEach((id, result) -> actual.put(id, result.status()));
            assertEquals(model.finish(), actual);

            for (JobResult result : results.values()) {
                String id = result.jobId();
                assertEquals(result.status(), execution.status(id), id);
                switch (result.status()) {
                    case SUCCEEDED -> assertEquals(id, result.value(), id);
                    case FAILED -> assertEquals("planned failure of " + id, result.error().getMessage());
                    case SKIPPED -> assertFalse(bodyStarted.contains(id), id + " was skipped but its code ran");
                    case CANCELLED -> {
                        assertNull(result.value(), id);
                        assertNull(result.error(), id);
                    }
                    default -> throw new AssertionError(id + " is not in a final status");
                }
            }
        }
    }

    // ------------------------------------------------------------------ expected outcome

    /** The scheduler's rules, single-threaded: what every job must end as. */
    private static final class Model {
        final Graph graph;
        final Map<String, JobStatus> status = new LinkedHashMap<>();
        final Map<String, List<String>> dependents = new LinkedHashMap<>();
        final Set<String> cancelledRoots = new HashSet<>();

        Model(Graph graph) {
            this.graph = graph;
            for (int i = 0; i < graph.size(); i++) {
                status.put(id(i), PENDING);
                dependents.put(id(i), new ArrayList<>());
            }
            for (int i = 0; i < graph.size(); i++) {
                for (String dep : graph.depsOf(i)) {
                    dependents.get(dep).add(id(i));
                }
            }
        }

        /** Same rule as Execution.cancel() while the gate is closed. */
        boolean cancel(String id) {
            for (String root : cancelledRoots) {
                if (ancestorsOf(id).contains(root)) {
                    throw new IllegalArgumentException("scenario cancels " + id + " after its root " + root
                            + "; the outcome would depend on whether " + root + " was already running");
                }
            }
            if (graph.depsOf(index(id)).isEmpty()) {
                cancelledRoots.add(id);
            }
            if (status.get(id) != PENDING) {
                return false;
            }
            status.put(id, CANCELLED);
            for (String below : descendantsOf(id)) {
                if (status.get(below) == PENDING) {
                    status.put(below, SKIPPED);
                }
            }
            return true;
        }

        /** Runs the rest in dependency order and returns the final status of every job. */
        Map<String, JobStatus> finish() {
            for (int i = 0; i < graph.size(); i++) {
                String id = id(i);
                if (status.get(id) != PENDING) {
                    continue;
                }
                boolean depsSucceeded = graph.depsOf(i).stream().allMatch(d -> status.get(d) == SUCCEEDED);
                if (!depsSucceeded) {
                    status.put(id, SKIPPED);
                } else {
                    status.put(id, graph.failures().contains(i) ? FAILED : SUCCEEDED);
                }
            }
            return status;
        }

        private Set<String> ancestorsOf(String id) {
            Set<String> seen = new HashSet<>();
            Deque<String> toVisit = new ArrayDeque<>(graph.depsOf(index(id)));
            while (!toVisit.isEmpty()) {
                String next = toVisit.poll();
                if (seen.add(next)) {
                    toVisit.addAll(graph.depsOf(index(next)));
                }
            }
            return seen;
        }

        private Set<String> descendantsOf(String id) {
            Set<String> seen = new HashSet<>();
            Deque<String> toVisit = new ArrayDeque<>(dependents.get(id));
            while (!toVisit.isEmpty()) {
                String next = toVisit.poll();
                if (seen.add(next)) {
                    toVisit.addAll(dependents.get(next));
                }
            }
            return seen;
        }

        private static int index(String id) {
            return Integer.parseInt(id.substring(1));
        }
    }
}
