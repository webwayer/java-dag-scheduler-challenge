package com.example.scheduler;

public enum JobStatus {
    PENDING, RUNNING, SUCCEEDED, FAILED, CANCELLED, SKIPPED;

    public boolean isTerminal() {
        return this != PENDING && this != RUNNING;
    }
}
