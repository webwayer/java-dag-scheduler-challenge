package com.example.scheduler;

import java.util.Set;

/** Minimal Job for tests: an id, dependencies, and a lambda body. */
record TestJob(String id, Set<String> dependsOn, Body body) implements Job {

    @FunctionalInterface
    interface Body {
        Object run(JobContext ctx) throws Exception;
    }

    static TestJob job(String id, Body body, String... deps) {
        return new TestJob(id, Set.of(deps), body);
    }

    /** A job that returns its own id. */
    static TestJob job(String id, String... deps) {
        return job(id, ctx -> id, deps);
    }

    @Override
    public Object run(JobContext ctx) throws Exception {
        return body.run(ctx);
    }
}
