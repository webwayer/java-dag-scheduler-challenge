package com.example.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Checks a collection of jobs before anything runs. Throws if it is not a valid DAG. */
final class GraphValidator {

    private GraphValidator() {
        // only a static method; no instances
    }

    static void validate(Collection<Job> jobs) {
        if (jobs == null) {
            throw new NullPointerException("jobs must not be null");
        }

        // id -> ids it depends on (in input order)
        Map<String, Set<String>> deps = new LinkedHashMap<>();
        for (Job job : jobs) {
            if (job == null) {
                throw new IllegalArgumentException("job must not be null");
            }
            String id = job.id();
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("job id must not be null or blank");
            }
            if (job.dependsOn() == null) {
                throw new IllegalArgumentException("dependsOn() of job " + id + " must not be null");
            }
            if (deps.containsKey(id)) {
                throw new IllegalArgumentException("duplicate job id: " + id);
            }
            deps.put(id, job.dependsOn());
        }

        for (String id : deps.keySet()) {
            for (String dep : deps.get(id)) {
                if (!deps.containsKey(dep)) {
                    throw new IllegalArgumentException("job " + id + " depends on unknown job " + dep);
                }
            }
        }

        checkNoCycles(deps);
    }

    /**
     * Kahn's algorithm: repeatedly "complete" a job whose dependencies are all completed.
     * Jobs that can never be completed are on a cycle (or depend on one).
     * Uses a loop, not recursion, so very long chains cannot overflow the stack.
     */
    private static void checkNoCycles(Map<String, Set<String>> deps) {
        Map<String, Integer> remaining = new HashMap<>();       // id -> dependencies not completed yet
        Map<String, List<String>> dependents = new HashMap<>(); // id -> ids that depend on it
        for (String id : deps.keySet()) {
            remaining.put(id, deps.get(id).size());
            dependents.put(id, new ArrayList<>());
        }
        for (String id : deps.keySet()) {
            for (String dep : deps.get(id)) {
                dependents.get(dep).add(id);
            }
        }

        Deque<String> ready = new ArrayDeque<>();
        for (String id : deps.keySet()) {
            if (remaining.get(id) == 0) {
                ready.add(id);
            }
        }

        int completed = 0;
        while (!ready.isEmpty()) {
            String id = ready.poll();
            completed++;
            for (String child : dependents.get(id)) {
                int left = remaining.get(child) - 1;
                remaining.put(child, left);
                if (left == 0) {
                    ready.add(child);
                }
            }
        }

        if (completed < deps.size()) {
            List<String> stuck = new ArrayList<>();
            for (String id : deps.keySet()) {
                if (remaining.get(id) > 0) {
                    stuck.add(id);
                }
            }
            throw new IllegalArgumentException("dependency cycle among jobs " + stuck);
        }
    }
}
