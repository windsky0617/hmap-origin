package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.OrderDecisionService;
import com.hmdp.service.VoucherOrderTransactionService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

import static com.hmdp.utils.RedisConstants.SECKILL_ACCEPTED_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_ORDER_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STREAM;

@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private SeckillVoucherMapper seckillVoucherMapper;
    @Autowired
    private RedisIdWorker redisIdWorker;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private VoucherOrderTransactionService transactionService;

    // 默认 S7 模式无需新表。切回 Stream 且需识别历史终态时启用 order-history。
    @Autowired(required = false)
    private OrderDecisionService decisions;

    // 启动时选择唯一的写入目标，库存、已购和受理记录仍沿用原来的 Key。
    private String orderStreamKey = SECKILL_STREAM;

    @Autowired
    void configureOrderStream(Environment environment) {
        orderStreamKey = environment.matchesProfiles(OrderKafkaConfiguration.PROFILE)
                ? OrderKafkaConfiguration.STREAM : SECKILL_STREAM;
    }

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

    // ============================================================
    // 用户秒杀请求入口
    // ============================================================

    /**
     * 【S6 已有】
     * 查询活动信息，生成订单 ID，执行 Lua 脚本。
     *
     * Lua 脚本负责：
     * 1. 校验活动状态和时间。
     * 2. 校验库存。
     * 3. 判断用户是否重复购买。
     * 4. Redis 库存预扣。
     * 5. 登记购买用户。
     * 6. 写入 Stream 订单消息和库存流水。
     * 7. 保存受理订单所属用户。
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        SeckillVoucherMapper.Activity activity = seckillVoucherMapper.findActivity(voucherId);
        // 1. 查询秒杀活动信息。
        if (activity == null) {
            return Result.fail(10001, "秒杀优惠券不存在");
        }
        // 2. 校验活动数据完整性。
        if (activity.status() == null || activity.beginMillis() == null
                || activity.endMillis() == null || activity.beginMillis() <= 0
                || activity.endMillis() < activity.beginMillis() || activity.stock() == null) {
            return Result.fail(10990, "秒杀活动数据异常");
        }
        // 3. 获取当前登录用户 ID。
        Long userId = UserHolder.getUser().getId();
        // 4. 生成订单 ID。
        long orderId = redisIdWorker.nextId("order");

        // 5. 执行 Lua 脚本，进行 Redis 原子预扣。
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                List.of(SECKILL_STOCK_KEY + voucherId, SECKILL_ORDER_KEY + voucherId,
                        orderStreamKey, SECKILL_ACCEPTED_KEY + orderId),
                voucherId.toString(), userId.toString(), Long.toString(orderId),
                activity.beginMillis().toString(), activity.endMillis().toString(),
                activity.status().toString(), activity.stock().toString()
        );

        if (result == null) {
            return Result.fail(10990, "秒杀服务繁忙，请稍后重试");
        }
        // 6. 根据 Lua 返回值构造响应结果。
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

    @Override
    public Result queryOrderResult(Long orderId) {
        Long userId = UserHolder.getUser().getId();

        // 只查本人订单。已落库的历史订单也能查到，取消、支付状态由订单业务另行处理。
        boolean created = lambdaQuery()
                .eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId, userId)
                .count() > 0;
        if (created) {
            return Result.ok("CREATED");
        }

        if (decisions != null && decisions.failedForOwner(orderId, userId)) {
            return Result.ok("FAILED");
        }

        // 缺少受理记录、记录过期和其他用户的订单给出相同的结果。
        String owner = stringRedisTemplate.opsForValue().get(SECKILL_ACCEPTED_KEY + orderId);
        return Result.ok(userId.toString().equals(owner) ? "PROCESSING" : "UNKNOWN");
    }

    // ============================================================
    // 异步订单落库入口与 Redisson 分布式锁
    // ============================================================
    /**
     * 获取用户级别的分布式锁。
     * 通过 Spring 事务代理调用创建订单的方法。
     */
    @Override
    public void createVoucherOrder(VoucherOrder voucherOrder) {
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
            if (decisions == null) {
                transactionService.createVoucherOrder(voucherOrder);
            } else {
                decisions.create(voucherOrder);
            }
        } finally {
            //事务结束后释放分布式锁。
            lock.unlock();
        }
    }
}
