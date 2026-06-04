package ru.miphi;

import lombok.extern.slf4j.Slf4j;
import ru.miphi.core.Observable;
import ru.miphi.observer.Observer;
import ru.miphi.scheduler.Scheduler;
import ru.miphi.scheduler.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@Slf4j
public class Main {

    private static final int WAIT_TIMEOUT_SECONDS = 3;

    public static void main(String[] args) throws InterruptedException {
        Scheduler ioScheduler = Schedulers.io();
        Scheduler singleScheduler = Schedulers.single();
        CountDownLatch completed = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5)
                .filter(number -> number % 2 != 0)
                .map(number -> "value-" + number)
                .subscribeOn(ioScheduler)
                .observeOn(singleScheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        log.info("[Demo] Received {} in {}", item, Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        log.error("[Demo] Failed", throwable);
                        completed.countDown();
                    }

                    @Override
                    public void onComplete() {
                        log.info("[Demo] Completed");
                        completed.countDown();
                    }
                });

        completed.await(WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        ioScheduler.shutdown();
        singleScheduler.shutdown();
    }

}
