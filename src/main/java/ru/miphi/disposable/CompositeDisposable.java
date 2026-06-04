package ru.miphi.disposable;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

public class CompositeDisposable implements Disposable {

    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private final List<Disposable> disposables = new CopyOnWriteArrayList<>();

    public void add(Disposable disposable) {
        if (disposed.get()) {
            disposable.dispose();
            return;
        }
        disposables.add(disposable);
        if (disposed.get()) {
            disposable.dispose();
        }
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            disposables.forEach(Disposable::dispose);
            disposables.clear();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }

}
