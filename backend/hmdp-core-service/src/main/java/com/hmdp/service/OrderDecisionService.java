package com.hmdp.service;

import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.dto.OrderEvent;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.OrderWriteException;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Objects;

import static com.hmdp.utils.RedisConstants.SECKILL_ACCEPTED_KEY;

/** 只在迁移后的 Kafka 模式或保留历史裁决的回退模式启用。 */
@Service
@Profile({OrderKafkaConfiguration.PROFILE, "order-history"})
public class OrderDecisionService {
    private final JdbcTemplate db;
    private final VoucherOrderTransactionService writer;
    private final StringRedisTemplate redis;

    public OrderDecisionService(JdbcTemplate db, VoucherOrderTransactionService writer,
                                StringRedisTemplate redis) {
        this.db = db;
        this.writer = writer;
        this.redis = redis;
    }

    private record Decision(String state, Long user, Long voucher) {
        boolean matches(long uid, long vid) {
            return Objects.equals(user, uid) && Objects.equals(voucher, vid);
        }
    }

    // 先占据主键，再锁实际存在的行。不能仅对一个不存在的订单做普通 SELECT。
    private Decision lock(long id) {
        db.update("""
                INSERT INTO tb_order_decision(order_id) VALUES (?)
                ON DUPLICATE KEY UPDATE order_id=order_id
                """, id);
        return db.queryForObject("""
                SELECT state,user_id,voucher_id FROM tb_order_decision
                WHERE order_id=? FOR UPDATE
                """, (rs, n) -> new Decision(rs.getString(1), rs.getObject(2, Long.class),
                rs.getObject(3, Long.class)), id);
    }

    // 仍在外层 Redisson 用户锁内。S7 的 REQUIRED 事务加入本事务，共用主库连接。
    @Transactional(rollbackFor = Exception.class)
    public void create(VoucherOrder order) {
        long id = order.getId(), uid = order.getUserId(), vid = order.getVoucherId();
        Decision d = lock(id);
        if (!"OPEN".equals(d.state())) {
            if (!d.matches(uid, vid)) {
                throw new OrderWriteException(OrderWriteException.Reason.ORDER_ID_CONFLICT,
                        "终态记录与订单身份冲突");
            }
            if ("FAILED".equals(d.state())) return; // 迟到事件已裁决，不能重新扣库存
            if (!"CREATED".equals(d.state()) || !matchesOrder(id, uid, vid)) {
                throw new IllegalStateException("已创建标记与真实订单不一致");
            }
            return;
        }
        writer.createVoucherOrder(order);
        finish(id, uid, vid, "CREATED", null, null);
    }

    public boolean failedForOwner(long id, long uid) {
        return Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM tb_order_decision d
                    WHERE d.order_id=? AND d.user_id=? AND d.state='FAILED'
                    AND NOT EXISTS(SELECT 1 FROM tb_voucher_order o WHERE o.id=d.order_id))
                """, Boolean.class, id, uid));
    }

    private boolean matchesOrder(long id, long uid, long vid) {
        return !db.queryForList("""
                SELECT id FROM tb_voucher_order
                WHERE id=? AND user_id=? AND voucher_id=? FOR UPDATE
                """, Long.class, id, uid, vid).isEmpty();
    }

    private void finish(long id, long uid, long vid, String target, String reason, String ref) {
        int rows = db.update("""
                UPDATE tb_order_decision
                   SET state=?,user_id=?,voucher_id=?,reason=?,failure_ref=?,compensation_state=?
                 WHERE order_id=? AND state='OPEN'
                """, target, uid, vid, reason, ref, "FAILED".equals(target) ? "PENDING" : "NONE", id);
        if (rows != 1) throw new IllegalStateException("订单状态已变化，回滚后重新核对");
    }

    // 以源主题、分区和位点去重。重复的 DLT 副本不反复裁决，同一订单的不同投递共享订单锁。
    @Transactional(rollbackFor = Exception.class)
    public String record(String ref, int partition, long offset, String reason,
                         OrderEvent event, String payload) {
        db.update("""
                INSERT INTO tb_order_dead_letter
                    (ref,dlt_partition,dlt_offset,order_id,reason,outcome,payload)
                VALUES (?,?,?,?,?,'NEW',?) ON DUPLICATE KEY UPDATE ref=ref
                """, ref, partition, offset, event == null ? null : Long.valueOf(event.orderId()),
                reason, event == null ? null : payload);
        String seen = db.queryForObject(
                "SELECT outcome FROM tb_order_dead_letter WHERE ref=? FOR UPDATE", String.class, ref);
        if (!"NEW".equals(seen)) return seen;
        String outcome = event == null ? "INVALID" : decide(event, reason, ref);
        if (db.update("UPDATE tb_order_dead_letter SET outcome=? WHERE ref=? AND outcome='NEW'",
                outcome, ref) != 1) throw new IllegalStateException("死信结果写入失败");
        return outcome;
    }

    private String decide(OrderEvent event, String reason, String ref) {
        long id = Long.parseLong(event.orderId());
        long uid = Long.parseLong(event.userId());
        long vid = Long.parseLong(event.voucherId());
        Decision d = lock(id);
        List<Boolean> existing = db.query("""
                SELECT user_id,voucher_id FROM tb_voucher_order WHERE id=? FOR UPDATE
                """, (rs, n) -> rs.getLong(1) == uid && rs.getLong(2) == vid, id);
        if (!existing.isEmpty()) {
            if (!existing.get(0)) return "IDENTITY_CONFLICT";
            if ("OPEN".equals(d.state())) finish(id, uid, vid, "CREATED", null, null);
            else if (!"CREATED".equals(d.state()) || !d.matches(uid, vid)) return "INCONSISTENT";
            return "CREATED";
        }
        if ("FAILED".equals(d.state())) return d.matches(uid, vid) ? "FAILED" : "IDENTITY_CONFLICT";
        if (!"OPEN".equals(d.state())) return "INCONSISTENT";
        if ("ORDER_ID_CONFLICT".equals(reason)) return "IDENTITY_CONFLICT";
        if (!"ALREADY_PURCHASED".equals(reason) && !"STOCK_UPDATE_FAILED".equals(reason)) {
            return "REVIEW";
        }

        // 不能仅凭消息内容判失败。原受理人记录过期或 Redis 不可用，先保留待核对。
        try {
            if (!event.userId().equals(redis.opsForValue().get(SECKILL_ACCEPTED_KEY + id))) {
                return "UNVERIFIED";
            }
        } catch (DataAccessException ex) {
            return "UNVERIFIED";
        }

        boolean confirmed;
        if ("ALREADY_PURCHASED".equals(reason)) {
            confirmed = !db.queryForList("""
                    SELECT id FROM tb_voucher_order
                    WHERE user_id=? AND voucher_id=? AND purchase_guard=1 AND id<>?
                    LIMIT 1 FOR UPDATE
                    """, Long.class, uid, vid, id).isEmpty();
        } else {
            List<Integer> stock = db.queryForList("""
                    SELECT stock FROM tb_seckill_voucher WHERE voucher_id=? FOR UPDATE
                    """, Integer.class, vid);
            confirmed = stock.size() == 1 && Integer.valueOf(0).equals(stock.get(0));
        }
        if (!confirmed) return "REVIEW";
        // 同一次 UPDATE登记可查询的待补偿项。
        finish(id, uid, vid, "FAILED", reason, ref);
        return "FAILED";
    }
}
