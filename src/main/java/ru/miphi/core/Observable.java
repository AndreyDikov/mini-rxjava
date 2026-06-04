package ru.miphi.core;

import org.jetbrains.annotations.NotNull;
import ru.miphi.disposable.BooleanDisposable;
import ru.miphi.disposable.CompositeDisposable;
import ru.miphi.disposable.Disposable;
import ru.miphi.observer.Observer;
import ru.miphi.scheduler.Scheduler;
import ru.miphi.source.Emitter;
import ru.miphi.source.OnSubscribe;
import ru.miphi.utils.IgnoreMethodUtil;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final OnSubscribe<T> source;

    private Observable(OnSubscribe<T> source) {
        this.source = source;
    }

    @NotNull
    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(Objects.requireNonNull(source));
    }

    @NotNull
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        BooleanDisposable disposable = new BooleanDisposable();
        SafeEmitter<T> emitter = new SafeEmitter<>(observer, disposable);
        try {
            source.subscribe(emitter);
        } catch (Throwable throwable) {
            emitter.onError(throwable);
        }
        return disposable;
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }
                try {
                    emitter.onNext(mapper.apply(item));
                } catch (Throwable throwable) {
                    emitter.onError(throwable);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                emitter.onError(throwable);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return create(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }
                try {
                    if (predicate.test(item)) {
                        emitter.onNext(item);
                    }
                } catch (Throwable throwable) {
                    emitter.onError(throwable);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                emitter.onError(throwable);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(emitter -> {
            CompositeDisposable compositeDisposable = new CompositeDisposable();
            Observable.this.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) {
                        compositeDisposable.dispose();
                        return;
                    }
                    try {
                        Observable<R> innerObservable = mapper.apply(item);
                        Disposable innerDisposable = innerObservable.subscribe(new Observer<>() {
                            @Override
                            public void onNext(R innerItem) {
                                emitter.onNext(innerItem);
                            }

                            @Override
                            public void onError(Throwable throwable) {
                                emitter.onError(throwable);
                            }

                            @Override
                            public void onComplete() {
                                IgnoreMethodUtil.ignore();
                            }
                        });
                        compositeDisposable.add(innerDisposable);
                    } catch (Throwable throwable) {
                        emitter.onError(throwable);
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    emitter.onError(throwable);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            });
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter -> {
            Disposable scheduledDisposable = scheduler.schedule(() -> Observable.this.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    emitter.onNext(item);
                }

                @Override
                public void onError(Throwable throwable) {
                    emitter.onError(throwable);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            }));
            if (emitter.isDisposed()) {
                scheduledDisposable.dispose();
            }
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                scheduler.schedule(() -> emitter.onNext(item));
            }

            @Override
            public void onError(Throwable throwable) {
                scheduler.schedule(() -> emitter.onError(throwable));
            }

            @Override
            public void onComplete() {
                scheduler.schedule(emitter::onComplete);
            }
        }));
    }

    private static class SafeEmitter<T> implements Emitter<T> {

        private final Observer<T> observer;
        private final Disposable disposable;
        private boolean terminated;

        private SafeEmitter(Observer<T> observer, Disposable disposable) {
            this.observer = observer;
            this.disposable = disposable;
        }

        @Override
        public void onNext(T item) {
            if (!terminated && !disposable.isDisposed()) {
                observer.onNext(item);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (!terminated && !disposable.isDisposed()) {
                terminated = true;
                observer.onError(throwable);
                disposable.dispose();
            }
        }

        @Override
        public void onComplete() {
            if (!terminated && !disposable.isDisposed()) {
                terminated = true;
                observer.onComplete();
                disposable.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }

    }

}
