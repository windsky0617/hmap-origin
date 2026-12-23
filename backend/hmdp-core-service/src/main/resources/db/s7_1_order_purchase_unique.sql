-- ============================================================
-- S7.1 订单落库事务与幂等
-- 为同一用户、同一优惠券增加数据库最终防重约束
--
-- 当前项目订单状态
-- 1 未支付
-- 2 已支付
-- 3 已核销
-- 4 已取消
-- 5 退款中
-- 6 已退款
--
-- 本次规则
-- 已取消订单释放购买名额
-- 其他状态继续占用购买名额
--
-- 请确认历史数据不存在重复的未取消订单后执行一次
-- ============================================================

ALTER TABLE tb_voucher_order

    -- 根据订单状态自动计算购买名额
    ADD COLUMN purchase_guard TINYINT UNSIGNED
        GENERATED ALWAYS AS (
            CASE
                WHEN status = 4 THEN NULL
                ELSE 1
            END
        ) STORED,

    -- 同一个用户、同一张券最多存在一笔未取消订单
    ADD UNIQUE KEY uk_voucher_order_purchase (
        user_id,
        voucher_id,
        purchase_guard
    );