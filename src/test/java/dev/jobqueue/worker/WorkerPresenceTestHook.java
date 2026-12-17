package dev.jobqueue.worker;

/** Lets tests replace what "crash" does, so a crash request doesn't halt the test JVM. */
public final class WorkerPresenceTestHook {
    private WorkerPresenceTestHook() {}

    public static void onCrash(WorkerPresence presence, Runnable action) {
        presence.crash = action;
    }
}
