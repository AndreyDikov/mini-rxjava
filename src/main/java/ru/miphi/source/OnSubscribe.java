package ru.miphi.source;

@FunctionalInterface
public interface OnSubscribe<T> {

    void subscribe(Emitter<T> emitter) throws Exception;

}
