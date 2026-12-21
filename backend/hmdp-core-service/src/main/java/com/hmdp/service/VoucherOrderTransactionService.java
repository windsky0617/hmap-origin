package com.hmdp.service;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderWriteException;
import com.hmdp.exception.OrderWriteException.Reason;
import com.hmdp.mapper.VoucherOrderMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

@Service
public class VoucherOrderTransactionService {

    private static final int CANCELLED_ORDER_STATUS = 4;

    private final VoucherOrderMapper orderMapper;
    private final ISeckillVoucherService seckillVoucherService;

    public VoucherOrderTransactionService(VoucherOrderMapper orderMapper,
                                          ISeckillVoucherService seckillVoucherService) {
        this.orderMapper = orderMapper;
        this.seckillVoucherService = seckillVoucherService;
    }

    // ============================================================
    // 创建数据库订单
    // ============================================================
    /**
     * 【S7.1 核心改造】
     * 1. 根据订单 ID 实现重复消费幂等。
     * 2. 区分同一订单重放与不同订单的业务冲突。
     * 3. 检查用户是否已有未取消订单。
     * 4. 条件扣减数据库库存。
     * 5. 创建订单。
     * 6. 任意数据库操作失败时通过异常触发事务回滚。
     */
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {

        //一人一单，并发安全问题：最开始是0，很多线程同时来，查到count都是0，都往下走去创建订单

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

        // 1. 根据订单 ID 判断是否为同一笔订单重复投递。
        VoucherOrder existingOrder = orderMapper.selectById(orderId);

        if (existingOrder != null) {

            // 订单ID、用户ID、优惠券ID完全一致，说明这笔订单之前已经成功创建
            // 例如数据库提交成功后，消费者还没来得及ACK就宕机了
            if (Objects.equals(existingOrder.getUserId(), userId)
                    && Objects.equals(existingOrder.getVoucherId(), voucherId)) {
                // 同一笔订单重复消费时直接正常返回。
                // 即使订单后续已经取消，也不能重新扣减库存。
                return;
            }
            // 相同订单号却对应不同用户或优惠券，属于数据冲突。
            throw new OrderWriteException(Reason.ORDER_ID_CONFLICT,
                    "订单号与已存在订单的用户或券不一致"
            );
        }

        // 2.查询订单，判断同一用户是否已经购买过同一张优惠券
        // ne表示不等于，排除已经取消的订单
        boolean alreadyPurchased = orderMapper.selectCount(Wrappers.<VoucherOrder>lambdaQuery()
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, voucherId)
                .ne(VoucherOrder::getStatus, CANCELLED_ORDER_STATUS)) > 0;

        //判断是否存在另一笔未取消的订单
        if (alreadyPurchased) {
            throw new OrderWriteException(Reason.ALREADY_PURCHASED,
                    "同一用户和券已有另一笔未取消的订单"
            );
        }


        // 3. 条件扣减 MySQL 库存，避免库存变成负数。
        boolean stockUpdated = seckillVoucherService.update()
                .setSql("stock = stock - 1") //set stock = stock - 1
                .eq("voucher_id", voucherId)
                .gt("stock", 0) //where voucher_id = ? and stock > 0
                .update();

        if (!stockUpdated) {
            // 库存不足或找不到对应库存记录时抛出异常。
            // 让 Spring 回滚事务，并阻止外层执行 ACK。
            throw new OrderWriteException(Reason.STOCK_UPDATE_FAILED,
                    "数据库扣减库存失败，voucherId=" + voucherId
            );
        }

        // 4. 保存订单，检查数据库插入结果。
        if (orderMapper.insert(voucherOrder) != 1) {
            // 保存订单失败，回滚前面已经扣减的MySQL库存
            throw new OrderWriteException(Reason.ORDER_INSERT_FAILED,
                    "数据库未成功插入订单，orderId=" + orderId
            );
        }

        // 方法正常结束后，Spring事务代理提交事务
        // 代理返回后外层才释放分布式锁，消息确认由消费者负责。
    }
}
