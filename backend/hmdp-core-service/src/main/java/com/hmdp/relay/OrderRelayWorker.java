package com.hmdp.relay;

import jakarta.annotation.PreDestroy;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** 仅由 order-kafka 配置创建，一个应用实例拥有一条 Relay 线程。 */
public final class OrderRelayWorker {
    private final VoucherOrderRelay relay;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(
            task -> new Thread(task, "order-redis-kafka-relay"));
    private boolean started;

    public OrderRelayWorker(VoucherOrderRelay relay) {
        this.relay = relay;
    }

    @EventListener(ApplicationReadyEvent.class)
    public synchronized void start() {
        if (!started && !executor.isShutdown()) {
            executor.execute(relay::run);
            started = true;
        }
    }

    @PreDestroy
    public synchronized void stop() {
        relay.stop();
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("订单中继线程未在 10 秒内退出，请检查 Pending");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
