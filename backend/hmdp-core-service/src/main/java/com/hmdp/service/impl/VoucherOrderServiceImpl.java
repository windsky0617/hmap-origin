package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.hmdp.utils.RedisConstants.SECKILL_ORDER_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STREAM;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private SeckillVoucherMapper seckillVoucherMapper;
    @Autowired
    private RedisIdWorker redisIdWorker;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;

    // 通过 Spring 代理对象调用事务方法，让 @Transactional 生效
    @Lazy
    @Resource
    private IVoucherOrderService self;

    // 已取消的订单状态
    private static final int CANCELLED_ORDER_STATUS = 4;

    // Redis Stream 消费组和消费者名称
    private static final String ORDER_GROUP = "g1";
    private static final String ORDER_CONSUMER = "c1";

    // Pending List 从最开始的位置读取
    private static final String PENDING_START = "0-0";

    // 阻塞等待新消息的时间，同时用于控制 Pending List 的扫描间隔
    private static final Duration READ_WAIT = Duration.ofSeconds(2);

    // 每次最多读取16条待确认的消息
    private static final int PENDING_BATCH_SIZE = 16;


    // DefaultRedisScript：SpringDataRedis封装的类，用来承载 Lua 脚本
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    // 静态代码块：类被加载的时候自动执行，只执行一次。适合一次性加载脚本。
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();//实例化一个 Lua 脚本容器对象

        // setLocation：指定 lua 脚本文件位置
        // ClassPathResource("seckill.lua")：去 resources 根目录下面读取 seckill.lua 文件
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);//脚本执行完返回的结果类型是long
    }


    // 1. 创建一个单线程线程池
    private final ExecutorService seckillOrderExecutor = Executors.newSingleThreadExecutor();

    // Spring Boot 应用准备完成后发布 ApplicationReadyEvent 事件
    @EventListener(ApplicationReadyEvent.class)
    public void startOrderConsumer() {
        // 项目启动完成之后，提交任务到线程池，提交后线程池里的线程会执行任务类里面的方法
        seckillOrderExecutor.submit(new VoucherOrderHandler());
    }

    @PreDestroy
    private void destroy() {
        seckillOrderExecutor.shutdownNow();
    }


    // 基于消息队列实现读取订单数据，交给子线程执行
    private class VoucherOrderHandler implements Runnable {

        // 记录上一次读取到的 Pending 消息ID，下一次从这个位置继续读取
        private String pendingCursor = PENDING_START;

        @Override
        public void run() {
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
                    if (seckillOrderExecutor.isShutdown()
                            || Thread.currentThread().isInterrupted()) {
                        return;
                    }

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
                handleVoucherOrder(order);

                // 3.ACK确认：XACK stream.orders g1 消息ID
                // 数据库事务提交成功，或者确认同一订单已经创建，才执行ACK
                stringRedisTemplate.opsForStream().acknowledge(
                        SECKILL_STREAM,
                        ORDER_GROUP,
                        record.getId()
                );

            } catch (Exception e) {
                // 订单处理失败时会跳过上面的ACK，消息保留在Pending List中等待重试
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


    @Override
    public Result seckillVoucher(Long voucherId) {
        SeckillVoucherMapper.Activity activity = seckillVoucherMapper.findActivity(voucherId);

        if (activity == null) {
            return Result.fail(10001, "秒杀优惠券不存在");
        }

        if (activity.status() == null || activity.beginMillis() == null
                || activity.endMillis() == null || activity.beginMillis() <= 0
                || activity.endMillis() < activity.beginMillis() || activity.stock() == null) {
            return Result.fail(10990, "秒杀活动数据异常");
        }

        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");

        // 执行lua
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                List.of(SECKILL_STOCK_KEY + voucherId, SECKILL_ORDER_KEY + voucherId, SECKILL_STREAM),
                voucherId.toString(), userId.toString(), Long.toString(orderId),
                activity.beginMillis().toString(), activity.endMillis().toString(),
                activity.status().toString(), activity.stock().toString()
        );

        if (result == null) {
            return Result.fail(10990, "秒杀服务繁忙，请稍后重试");
        }

        return switch (result.intValue()) {
            case 0 -> Result.ok(orderId);
            case 10002 -> Result.fail(10002, "秒杀尚未开始");
            case 10003 -> Result.fail(10003, "秒杀已经结束");
            case 10004 -> Result.fail(10004, "秒杀库存未就绪");
            case 10005 -> Result.fail(10005, "库存不足");
            case 10006 -> Result.fail(10006, "不能重复下单");
            case 10011 -> Result.fail(10011, "优惠券已下架");
            case 10012 -> Result.fail(10012, "优惠券已过期");
            default -> {
                log.error("秒杀预扣数据异常，voucherId={}，脚本返回={}", voucherId, result);
                yield Result.fail(10990, "秒杀数据异常，请稍后重试");
            }
        };
    }


    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        // 1.获取用户
        Long userId = voucherOrder.getUserId();

        // 2.创建锁对象
        // 已经在redis里做了并发判断，这里再加一层用户级分布式锁进行兜底
        RLock lock = redissonClient.getLock("lock:order:" + userId);

        // 3.获取锁
        boolean isLock = lock.tryLock();//redisson的知识

        // 4.判断是否获取成功
        if (!isLock) {
            throw new IllegalStateException("获取订单锁失败，消息将稍后重试");
        }

        try {
            // 通过Spring代理对象调用事务方法
            self.createVoucherOrder(voucherOrder);
        } finally {
            // 释放锁
            lock.unlock();
        }
    }


    @Override
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {

        // 5.一人一单，并发安全问题：最开始是0，很多线程同时来，查到count都是0，都往下走去创建订单
        Long orderId = voucherOrder.getId();
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();

        // 使用synchronized (userId.toString().intern())加锁时
        // userId是 Long 类型。userId.toString()每次调用，可能得到不同的 String 对象。
        // 举例子：用户 id=1001
        // 线程 1：userId.toString() → 新建字符串对象 s1="1001"
        // 线程 2：userId.toString() → 新建字符串对象 s2="1001"
        // s1,s2内容一样，但是可能是两个独立的对象
        // synchronized 锁的是对象本身，不是对象内容
        // String.intern()：去字符串常量池查找。================================
        // 如果常量池里面已经存在这个字符串（内容相同），直接返回常量池里那个字符串对象的引用。
        // 如果常量池没有，就把这个字符串放入常量池，返回常量池引用。
        // 相同内容的字符串，调用 intern 之后，拿到的是同一个对象引用！
        // synchronized只能在同一个JVM中生效，当前项目使用Redisson分布式锁。

        // 5.1先根据订单ID查询，判断是否为同一笔订单重复消费
        VoucherOrder existingOrder = getById(orderId);

        if (existingOrder != null) {

            // 订单ID、用户ID、优惠券ID完全一致，说明这笔订单之前已经成功创建
            // 例如数据库提交成功后，消费者还没来得及ACK就宕机了
            if (Objects.equals(existingOrder.getUserId(), userId)
                    && Objects.equals(existingOrder.getVoucherId(), voucherId)) {
                return;
            }

            throw new IllegalStateException(
                    "订单号与已存在订单的用户或券不一致"
            );
        }

        // 5.2查询订单，判断同一用户是否已经购买过同一张优惠券
        // ne表示不等于，排除已经取消的订单
        boolean alreadyPurchased = lambdaQuery()
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, voucherId)
                .ne(VoucherOrder::getStatus, CANCELLED_ORDER_STATUS)
                .count() > 0;

        // 5.3判断是否存在另一笔未取消的订单
        if (alreadyPurchased) {
            throw new IllegalStateException(
                    "同一用户和券已有另一笔未取消的订单"
            );
        }

        // 6.扣减库存，解决超卖问题

        // 原本的乐观锁写法：.eq("stock", voucher.getStock())
        // 扣减库存时再次判断此时的库存和之前查询时的库存数量是否相同，类似CAS法

        // 现在改为.gt("stock", 0)，两个并发线程确实都可以在逻辑上“看到 stock>0”，
        // 但是它们不能在数据库里同时完成对同一行的扣减；
        // 数据库对同一行的update是串行排队执行的。======行锁
        // 每次执行UPDATE时重新判断stock > 0，防止库存扣成负数

        boolean stockUpdated = seckillVoucherService.update()
                .setSql("stock = stock - 1") //set stock = stock - 1
                .eq("voucher_id", voucherId)
                .gt("stock", 0) //where voucher_id = ? and stock > 0
                .update();

        if (!stockUpdated) {
            // 抛出异常，让Spring感知事务失败，同时阻止外层消费者执行ACK
            throw new IllegalStateException(
                    "数据库扣减库存失败，voucherId=" + voucherId
            );
        }

        // 7.创建订单
        if (!save(voucherOrder)) {
            // 保存订单失败，回滚前面已经扣减的MySQL库存
            throw new IllegalStateException(
                    "数据库未成功插入订单，orderId=" + orderId
            );
        }

        // 方法正常结束后，Spring事务代理提交事务
        // 提交完成后释放分布式锁，最后由processRecord()执行ACK
    }
}