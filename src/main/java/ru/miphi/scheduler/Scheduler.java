package ru.miphi.scheduler;

import ru.miphi.disposable.Disposable;

public interface Scheduler {

    Disposable schedule(Runnable task);

    void shutdown();

}
