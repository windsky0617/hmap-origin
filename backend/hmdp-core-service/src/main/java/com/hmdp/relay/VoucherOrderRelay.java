package com.hmdp.relay;

import com.hmdp.dto.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** 由独立入口的主线程运行。单实例串行投递，多个实例可以共用一个 Redis 组。 */
public final class VoucherOrderRelay {
    private static final Logger log = LoggerFactory.getLogger(VoucherOrderRelay.class);
    private final RedisOrderStream source;
    private final OrderEventPublisher publisher;
    private volatile boolean running = true;

    public VoucherOrderRelay(RedisOrderStream source, OrderEventPublisher publisher) {
        this.source = source;
        this.publisher = publisher;
    }

    public void run() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                // 每轮最多接管一条旧消息，再取一条新消息，避免一方长期占满处理时间。
                forward(source.claimIdle(), "CLAIM");
                if (running && !Thread.currentThread().isInterrupted()) {
                    forward(source.readNew(), "NEW");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException ex) {
                if (!running || Thread.currentThread().isInterrupted()) {
                    return;
                }
                log.error("REDIS_ERROR 检查连接、消费组与脚本执行权限；稍后重试", ex);
                try {
                    TimeUnit.SECONDS.sleep(2);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void forward(RedisOrderStream.Entry entry, String kind) throws InterruptedException {
        if (entry == null || !running) {
            return;
        }
        String id = entry.streamId();
        OrderEvent event;
        try {
            event = StreamOrderEventMapper.from(entry.fields());
        } catch (IllegalArgumentException ex) {
            log.error("INVALID_ENTRY streamId={} 保留 Pending，需核对预扣流水，异常类型={}",
                    id, ex.getClass().getSimpleName());
            return;
        }

        log.info("RELAY_READ kind={} streamId={} messageId={}", kind, id, event.messageId());
        OrderEventPublisher.Receipt receipt;
        try {
            receipt = publisher.publish(event).get(20, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            Throwable cause = ex;
            while (cause.getCause() != null && cause.getCause() != cause) {
                cause = cause.getCause();
            }
            log.warn("SEND_UNCONFIRMED streamId={} messageId={} cause={} 本次不执行 XACK",
                    id, event.messageId(), cause.getClass().getSimpleName());
            TimeUnit.SECONDS.sleep(2);
            return;
        }

        log.info("KAFKA_CONFIRMED streamId={} messageId={} topic={} partition={} offset={}",
                id, event.messageId(), receipt.topic(), receipt.partition(), receipt.offset());
        if (!running || Thread.currentThread().isInterrupted()) {
            return;
        }
        // 故障实验可在下一行设置断点，模拟 Broker 已确认、Redis 尚未 XACK。
        long ack = source.acknowledgeIfOwner(id);
        if (ack == 1L) {
            log.info("STREAM_ACKED streamId={} messageId={}", id, event.messageId());
        } else {
            log.warn("ACK_SKIPPED streamId={} messageId={} result={} (0 已不在 Pending，-1 已被接管)",
                    id, event.messageId(), ack);
        }
    }

    public void stop() {
        running = false;
    }
}
