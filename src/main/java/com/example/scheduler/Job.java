package com.example.scheduler;

import java.util.Set;

/** A unit of work in a DAG. A job may start only after all of its dependencies have succeeded. */
public interface Job {
    String id();

    /** Ids of direct dependencies. */
    Set<String> dependsOn();

    Object run(JobContext ctx) throws Exception;
}
