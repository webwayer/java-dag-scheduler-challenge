package com.example.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Validated, immutable snapshot of a job graph.
 *
 * <p>{@link Job#id()} and {@link Job#dependsOn()} are read exactly once here and copied, so a job
 * that returns different values on later calls cannot change the graph after validation.
 */
final class JobGraph {

    /** Jobs in input order (keeps results and error messages deterministic). */
    private final Map<String, Job> jobs;
    private final Map<String, Set<String>> dependencies;
    private final Map<String, List<String>> dependents;

    private JobGraph(Map<String, Job> jobs, Map<String, Set<String>> dependencies,
                     Map<String, List<String>> dependents) {
        this.jobs = jobs;
        this.dependencies = dependencies;
        this.dependents = dependents;
    }

    /**
     * @throws NullPointerException     if {@code jobs} is null
     * @throws IllegalArgumentException for a null job, null/blank id, null dependency set,
     *                                  duplicate id, unknown dependency, or a cycle
     */
    static JobGraph of(Collection<Job> input) {
        Objects.requireNonNull(input, "jobs");

        Map<String, Job> jobs = new LinkedHashMap<>();
        Map<String, Set<String>> dependencies = new HashMap<>();
        for (Job job : input) {
            if (job == null) {
                throw new IllegalArgumentException("Job must not be null");
            }
            String id = job.id();
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("Job id must not be null or blank: " + job);
            }
            Set<String> deps = job.dependsOn();
            if (deps == null) {
                throw new IllegalArgumentException("dependsOn() must not be null for job '" + id + "'");
            }
            if (jobs.putIfAbsent(id, job) != null) {
                throw new IllegalArgumentException("Duplicate job id '" + id + "'");
            }
            dependencies.put(id, Collections.unmodifiableSet(new LinkedHashSet<>(deps)));
        }

        Map<String, List<String>> dependents = new HashMap<>();
        for (String id : jobs.keySet()) {
            dependents.put(id, new ArrayList<>());
        }
        for (String id : jobs.keySet()) {
            for (String dep : dependencies.get(id)) {
                if (!jobs.containsKey(dep)) {
                    throw new IllegalArgumentException(
                            "Job '" + id + "' depends on unknown job '" + dep + "'");
                }
                dependents.get(dep).add(id);
            }
        }

        checkAcyclic(jobs.keySet(), dependencies, dependents);
        return new JobGraph(jobs, dependencies, dependents);
    }

    /**
     * Kahn's algorithm: repeatedly remove jobs with no unprocessed dependencies. If some jobs are
     * left over, they are on a cycle or downstream of one; we then walk the leftovers to report one
     * concrete cycle. Iterative, so deep graphs cannot overflow the stack.
     */
    private static void checkAcyclic(Set<String> ids, Map<String, Set<String>> dependencies,
                                     Map<String, List<String>> dependents) {
        Map<String, Integer> remaining = new HashMap<>();
        Deque<String> ready = new ArrayDeque<>();
        for (String id : ids) {
            int n = dependencies.get(id).size();
            remaining.put(id, n);
            if (n == 0) {
                ready.add(id);
            }
        }
        int processed = 0;
        while (!ready.isEmpty()) {
            String id = ready.poll();
            processed++;
            for (String dependent : dependents.get(id)) {
                if (remaining.merge(dependent, -1, Integer::sum) == 0) {
                    ready.add(dependent);
                }
            }
        }
        if (processed == ids.size()) {
            return;
        }
        throw new IllegalArgumentException("Dependency cycle detected: " + findCycle(ids, dependencies, remaining));
    }

    /**
     * Every leftover job has at least one leftover dependency, so following leftover dependencies
     * from any leftover job must eventually revisit a job; the revisited segment is a cycle.
     */
    private static String findCycle(Set<String> ids, Map<String, Set<String>> dependencies,
                                    Map<String, Integer> remaining) {
        String start = ids.stream().filter(id -> remaining.get(id) > 0).findFirst().orElseThrow();
        List<String> path = new ArrayList<>();
        Map<String, Integer> indexInPath = new HashMap<>();
        String current = start;
        while (!indexInPath.containsKey(current)) {
            indexInPath.put(current, path.size());
            path.add(current);
            current = dependencies.get(current).stream()
                    .filter(dep -> remaining.get(dep) > 0)
                    .findFirst()
                    .orElseThrow();
        }
        // path[i] depends on path[i+1]; print in execution order ("a -> b" means a runs before b).
        List<String> cycle = new ArrayList<>(path.subList(indexInPath.get(current), path.size()));
        Collections.reverse(cycle);
        // Start from the cycle member that comes first in the input, so the message is stable.
        String first = ids.stream().filter(cycle::contains).findFirst().orElseThrow();
        Collections.rotate(cycle, -cycle.indexOf(first));
        cycle.add(cycle.get(0));
        return String.join(" -> ", cycle);
    }

    Collection<String> ids() {
        return jobs.keySet();
    }

    Job job(String id) {
        return jobs.get(id);
    }

    Set<String> dependenciesOf(String id) {
        return dependencies.get(id);
    }

    List<String> dependentsOf(String id) {
        return dependents.get(id);
    }

    int size() {
        return jobs.size();
    }
}
