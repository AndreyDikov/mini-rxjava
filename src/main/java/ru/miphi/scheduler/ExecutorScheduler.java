package ru.miphi.scheduler;

import lombok.extern.slf4j.Slf4j;
import ru.miphi.disposable.Disposable;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class ExecutorScheduler implements Scheduler {

    private final ExecutorService executorService;

    public ExecutorScheduler(ExecutorService executorService) {
        this.executorService = executorService;
    }

    @Override
    public Disposable schedule(Runnable task) {
        ScheduledTaskDisposable disposable = new ScheduledTaskDisposable();
        Future<?> future = executorService.submit(() -> {
            if (disposable.isDisposed()) {
                return;
            }
            try {
                task.run();
            } catch (RuntimeException exception) {
                log.error("[Scheduler] Scheduled task failed", exception);
                throw exception;
            }
        });
        disposable.setFuture(future);
        return disposable;
    }

    @Override
    public void shutdown() {
        executorService.shutdownNow();
    }

    private static class ScheduledTaskDisposable implements Disposable {

        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Future<?> future;

        private void setFuture(Future<?> future) {
            this.future = future;
            if (disposed.get()) {
                future.cancel(true);
            }
        }

        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true) && future != null) {
                future.cancel(true);
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

    }

}
