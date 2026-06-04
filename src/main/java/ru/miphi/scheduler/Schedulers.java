package ru.miphi.scheduler;

import org.jetbrains.annotations.NotNull;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class Schedulers {

    private static final int COMPUTATION_POOL_SIZE = Runtime.getRuntime().availableProcessors();

    private Schedulers() {
    }

    @NotNull
    public static Scheduler io() {
        return new ExecutorScheduler(Executors.newCachedThreadPool());
    }

    @NotNull
    public static Scheduler computation() {
        return new ExecutorScheduler(Executors.newFixedThreadPool(COMPUTATION_POOL_SIZE));
    }

    @NotNull
    public static Scheduler single() {
        return new ExecutorScheduler(Executors.newSingleThreadExecutor());
    }

    @NotNull
    public static Scheduler from(ExecutorService executorService) {
        return new ExecutorScheduler(executorService);
    }

}
