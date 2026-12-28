package com.hmdp.consumer;

import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderWriteException;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.hmdp.utils.RedisConstants.SECKILL_STREAM;

@Slf4j
@Component
@Profile("!" + OrderKafkaConfiguration.PROFILE)
public class VoucherOrderStreamConsumer {

    private final StringRedisTemplate stringRedisTemplate;
    private final IVoucherOrderService voucherOrderService;

    public VoucherOrderStreamConsumer(StringRedisTemplate stringRedisTemplate,
                                      IVoucherOrderService voucherOrderService) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.voucherOrderService = voucherOrderService;
    }

    // Redis Stream 消费组和消费者名称
    private static final String ORDER_GROUP = "g1";
    private static final String ORDER_CONSUMER = "c1";

    // Pending List 从最开始的位置读取
    private static final String PENDING_START = "0-0";

    // 阻塞等待新消息的时间，同时用于控制 Pending List 的扫描间隔
    private static final Duration READ_WAIT = Duration.ofSeconds(2);

    // 每次最多读取16条待确认的消息
    private static final int PENDING_BATCH_SIZE = 16;

    // 1. 创建一个单线程线程池
    private final ExecutorService seckillOrderExecutor = Executors.newSingleThreadExecutor();

    // Spring Boot 应用准备完成后发布 ApplicationReadyEvent 事件
    @EventListener(ApplicationReadyEvent.class)
    public void startOrderConsumer() {
        // 项目启动完成之后，提交任务到线程池，提交后线程池里的线程会执行任务类里面的方法
        seckillOrderExecutor.submit(this::consume);
    }

    @PreDestroy
    private void destroy() {
        seckillOrderExecutor.shutdownNow();
    }

    // 基于消息队列实现读取订单数据，交给子线程执行
    // 记录上一次读取到的 Pending 消息ID，下一次从这个位置继续读取
    private String pendingCursor = PENDING_START;

    private void consume() {
        boolean streamReady = false;

        // 第一次进入循环时，立即检查是否存在上次未处理完成的订单
        long nextPendingScan = System.nanoTime();

        while (!seckillOrderExecutor.isShutdown()
                && !Thread.currentThread().isInterrupted()) {

            try {
                if (!streamReady) {
                    initStream();
                    streamReady = true;
                }

                // 定期检查 Pending List，即使没有新消息也能恢复之前未确认的订单
                if (System.nanoTime() - nextPendingScan >= 0) {
                    handlePendingPage();
                    nextPendingScan = System.nanoTime() + READ_WAIT.toNanos();
                }

                // 1.获取消息队列中的订单信息
                // XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
                List<MapRecord<String, Object, Object>> records =
                        stringRedisTemplate.opsForStream().read(
                                Consumer.from(ORDER_GROUP, ORDER_CONSUMER),//GROUP g1 c1
                                StreamReadOptions.empty().count(1).block(READ_WAIT),//COUNT 1 BLOCK 2000
                                StreamOffset.create(SECKILL_STREAM, ReadOffset.lastConsumed())
                                // >：只读取这个消费组里，从来没有发给过任何消费者的新消息
                        );

                // 2.判断消息获取是否成功
                if (records == null || records.isEmpty()) {
                    // 当前没有消息，继续下一次循环
                    continue;
                }

                // 3.解析消息中的订单信息并处理订单
                for (MapRecord<String, Object, Object> record : records) {
                    processRecord(record);
                }

            } catch (Exception e) {

                //应用正在关闭时结束消费者线程。
                if (seckillOrderExecutor.isShutdown()
                        || Thread.currentThread().isInterrupted()) {
                    return;
                }

                // Redis 连接或读取异常后重新检查消费组。
                streamReady = false;
                log.error("读取订单 Stream 失败", e);

                // Redis 连接异常时，等待1秒再尝试读取，避免不断循环报错
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void initStream() {
        try {
            // XGROUP CREATE stream.orders g1 0-0 MKSTREAM
            // 0-0 表示首次创建消费组时，从消息流最开始的位置消费
            // MKSTREAM 表示消息流不存在时自动创建
            stringRedisTemplate.opsForStream().createGroup(
                    SECKILL_STREAM,
                    ReadOffset.from(PENDING_START),
                    ORDER_GROUP
            );

            log.info("订单消费组创建成功，stream={}，group={}",
                    SECKILL_STREAM, ORDER_GROUP);

        } catch (DataAccessException e) {
            Throwable cause = e.getMostSpecificCause();

            // BUSYGROUP 表示消费组已经存在，继续使用已有的消费进度
            if (cause.getMessage() != null
                    && cause.getMessage().contains("BUSYGROUP")) {
                return;
            }

            throw e;
        }
    }

    /**
     * 分批读取当前消费者名下的待确认消息。
     * 每次最多读取 16 条。
     * 通过游标记录读取进度，避免一条失败消息长期阻塞后面的正常订单
     */
    private void handlePendingPage() {

        // 1.获取Pending-list中的订单信息
        // XREADGROUP GROUP g1 c1 COUNT 16 STREAMS stream.orders 0-0
        List<MapRecord<String, Object, Object>> records =
                stringRedisTemplate.opsForStream().read(
                        Consumer.from(ORDER_GROUP, ORDER_CONSUMER),//GROUP g1 c1
                        StreamReadOptions.empty().count(PENDING_BATCH_SIZE),
                        StreamOffset.create(SECKILL_STREAM, ReadOffset.from(pendingCursor))
                        // 指定消息ID表示读取当前消费者名下，ID大于该位置的未确认消息
                );

        // 2.判断消息获取是否成功
        if (records == null || records.isEmpty()) {
            // 已经扫描到末尾，重置游标，下一轮从头检查
            pendingCursor = PENDING_START;
            return;
        }

        // 3.解析消息中的订单信息
        for (MapRecord<String, Object, Object> record : records) {

            // 先记录当前消息ID，即使该订单处理失败，也可以继续处理后面的订单
            pendingCursor = record.getId().getValue();

            processRecord(record);
        }
    }

    // 新消息和 Pending List 中的历史消息统一交给这个方法处理
    private void processRecord(MapRecord<String, Object, Object> record) {

        // MapRecord中，第一个String是Stream的Key类型
        // 后面两个Object是消息中字段名和字段值的类型
        // record.getId()获取Redis自动生成的消息ID
        Map<Object, Object> fields = record.getValue();//获取消息内容

        try {
            // 1.从消息中提取订单ID、用户ID和优惠券ID
            VoucherOrder order = new VoucherOrder()
                    .setId(readPositiveId(fields, "id"))
                    .setUserId(readPositiveId(fields, "userId"))
                    .setVoucherId(readPositiveId(fields, "voucherId"));

            // 2.如果获取成功，可以下单
            voucherOrderService.createVoucherOrder(order);

            // 3.ACK确认：XACK stream.orders g1 消息ID
            // 数据库事务提交成功，或者确认同一订单已经创建，才执行ACK
            stringRedisTemplate.opsForStream().acknowledge(
                    SECKILL_STREAM,
                    ORDER_GROUP,
                    record.getId()
            );

        } catch (OrderWriteException e) {
            log.warn("订单落库失败，streamId={}，reason={}，detail={}",
                    record.getId(), e.getReason(), e.getMessage());
        } catch (Exception e) {
            // 处理失败时跳过 ACK。若 ACK 的响应丢失，消息可能已确认，重放由订单幂等保护。
            log.error("订单消息处理或确认异常，streamId={}",
                    record.getId(), e);
        }
    }

    // 校验消息中的ID是否存在，并将字符串转换为Long类型
    private Long readPositiveId(Map<Object, Object> fields, String field) {
        Object value = fields.get(field);

        if (value == null) {
            throw new IllegalArgumentException("订单消息缺少字段 " + field);
        }

        long id = Long.parseLong(value.toString());

        if (id <= 0) {
            throw new IllegalArgumentException(
                    "订单消息字段必须为正整数 " + field
            );
        }

        return id;
    }
}
