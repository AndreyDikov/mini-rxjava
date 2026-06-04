package ru.miphi;

import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.miphi.core.Observable;
import ru.miphi.disposable.Disposable;
import ru.miphi.observer.Observer;
import ru.miphi.scheduler.Scheduler;
import ru.miphi.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class MiniRxJavaTest {

    private static final int WAIT_TIMEOUT_SECONDS = 2;
    private static final int SOURCE_VALUE = 5;
    private static final int MULTIPLIER = 2;
    private static final int EXPECTED_MAPPED_VALUE = 10;
    private static final int EXPECTED_FILTERED_ITEMS_COUNT = 2;
    private static final int EXPECTED_FLAT_MAP_ITEMS_COUNT = 4;
    private static final int EXPECTED_ITEMS_BEFORE_DISPOSE = 1;

    @Test
    @DisplayName("Должен применять оператор map")
    void shouldApplyMapOperator() {
        List<Integer> result = new ArrayList<>();

        Observable.just(SOURCE_VALUE)
                .map(value -> value * MULTIPLIER)
                .subscribe(simpleObserver(result));

        assertEquals(List.of(EXPECTED_MAPPED_VALUE), result);
    }

    @Test
    @DisplayName("Должен применять оператор filter")
    void shouldApplyFilterOperator() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4)
                .filter(value -> value % 2 == 0)
                .subscribe(simpleObserver(result));

        assertEquals(EXPECTED_FILTERED_ITEMS_COUNT, result.size());
        assertEquals(List.of(2, 4), result);
    }

    @Test
    @DisplayName("Должен применять оператор flatMap")
    void shouldApplyFlatMapOperator() {
        List<String> result = new ArrayList<>();

        Observable.just("A", "B")
                .flatMap(value -> Observable.just(value + "1", value + "2"))
                .subscribe(simpleObserver(result));

        assertEquals(EXPECTED_FLAT_MAP_ITEMS_COUNT, result.size());
        assertEquals(List.of("A1", "A2", "B1", "B2"), result);
    }

    @Test
    @DisplayName("Должен передавать ошибку в onError")
    void shouldPassErrorToOnError() {
        RuntimeException expectedException = new RuntimeException("test error");
        AtomicReference<Throwable> actualException = new AtomicReference<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.<Integer>create(emitter -> emitter.onError(expectedException))
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(@NotNull Integer item) {
                        fail("Элементы не должны поступать при ошибке");
                    }

                    @Override
                    public void onError(@NotNull Throwable throwable) {
                        actualException.set(throwable);
                    }

                    @Override
                    public void onComplete() {
                        completed.set(true);
                    }
                });

        assertEquals(expectedException, actualException.get());
        assertFalse(completed.get());
    }

    @Test
    @DisplayName("Должен выполнять подписку на отдельном Scheduler через subscribeOn")
    void shouldUseSubscribeOnScheduler() throws InterruptedException {
        Scheduler scheduler = Schedulers.single();
        CountDownLatch completed = new CountDownLatch(1);
        AtomicReference<String> subscriptionThreadName = new AtomicReference<>();
        String testThreadName = Thread.currentThread().getName();

        try {
            Observable.<Integer>create(emitter -> {
                        subscriptionThreadName.set(Thread.currentThread().getName());
                        emitter.onNext(1);
                        emitter.onComplete();
                    })
                    .subscribeOn(scheduler)
                    .subscribe(new Observer<>() {
                        @Override
                        public void onNext(@NotNull Integer item) {
                            assertEquals(1, item);
                        }

                        @Override
                        public void onError(@NotNull Throwable throwable) {
                            completed.countDown();
                            fail("Ошибка не должна возникать при проверке subscribeOn", throwable);
                        }

                        @Override
                        public void onComplete() {
                            completed.countDown();
                        }
                    });

            assertTrue(completed.await(WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertNotNull(subscriptionThreadName.get());
            assertNotEquals(testThreadName, subscriptionThreadName.get());
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    @DisplayName("Должен передавать события на отдельный Scheduler через observeOn")
    void shouldUseObserveOnScheduler() throws InterruptedException {
        Scheduler scheduler = Schedulers.single();
        CountDownLatch completed = new CountDownLatch(1);
        AtomicReference<String> observerThreadName = new AtomicReference<>();
        String testThreadName = Thread.currentThread().getName();

        try {
            Observable.just(1)
                    .observeOn(scheduler)
                    .subscribe(new Observer<>() {
                        @Override
                        public void onNext(@NotNull Integer item) {
                            observerThreadName.set(Thread.currentThread().getName());
                        }

                        @Override
                        public void onError(@NotNull Throwable throwable) {
                            completed.countDown();
                            fail("Ошибка не должна возникать при проверке observeOn", throwable);
                        }

                        @Override
                        public void onComplete() {
                            completed.countDown();
                        }
                    });

            assertTrue(completed.await(WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertNotNull(observerThreadName.get());
            assertNotEquals(testThreadName, observerThreadName.get());
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    @DisplayName("Должен отменять подписку через Disposable")
    void shouldDisposeSubscription() throws InterruptedException {
        Scheduler scheduler = Schedulers.single();
        CountDownLatch firstItemReceived = new CountDownLatch(1);
        CountDownLatch sourceFinished = new CountDownLatch(1);
        List<Integer> result = new ArrayList<>();

        try {
            Disposable disposable = Observable.<Integer>create(emitter -> {
                        emitter.onNext(1);
                        firstItemReceived.countDown();
                        sourceFinished.await(WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        if (!emitter.isDisposed()) {
                            emitter.onNext(2);
                        }
                        emitter.onComplete();
                    })
                    .subscribeOn(scheduler)
                    .subscribe(simpleObserver(result));

            assertTrue(firstItemReceived.await(WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            disposable.dispose();
            sourceFinished.countDown();

            assertTrue(disposable.isDisposed());
            assertEquals(EXPECTED_ITEMS_BEFORE_DISPOSE, result.size());
            assertEquals(List.of(1), result);
        } finally {
            sourceFinished.countDown();
            scheduler.shutdown();
        }
    }

    @NotNull
    private static <T> Observer<T> simpleObserver(List<T> result) {
        return new Observer<>() {
            @Override
            public void onNext(@NotNull T item) {
                result.add(item);
            }

            @Override
            public void onError(@NotNull Throwable throwable) {
                fail("Ошибка не ожидалась", throwable);
            }

            @Override
            public void onComplete() {
            }
        };
    }

}
