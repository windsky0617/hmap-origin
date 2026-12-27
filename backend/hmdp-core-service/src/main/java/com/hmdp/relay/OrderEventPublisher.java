package com.hmdp.relay;

import com.hmdp.dto.OrderEvent;

import java.util.concurrent.CompletableFuture;

/** Future 正常完成才表示收到写入回执。失败或超时均不能确认 Redis 消息。 */
public interface OrderEventPublisher {
    record Receipt(String topic, int partition, long offset) {
    }

    CompletableFuture<Receipt> publish(OrderEvent event);
}
