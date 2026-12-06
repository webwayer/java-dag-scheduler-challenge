package com.example.scheduler;

import java.util.Collection;

public interface JobScheduler extends AutoCloseable {
    /** Validates the graph, starts it, and returns immediately. */
    Execution execute(Collection<Job> jobs);

    @Override
    void close();
}
