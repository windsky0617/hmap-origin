package com.hmdp.consumer;

import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.dto.OrderEvent;
import com.hmdp.relay.KafkaOrderEventPublisher;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.SECKILL_ACCEPTED_KEY;

/** 仅限人工核对后，临时启动单个实例重放一条技术失败。没有对外 HTTP 入口。 */
@Component
@Profile("order-kafka & order-replay")
public class OrderReplayRunner implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(OrderReplayRunner.class);
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final KafkaOrderEventPublisher publisher;
    private final String ref;

    public OrderReplayRunner(JdbcTemplate db, StringRedisTemplate redis,
                             KafkaTemplate<String, String> kafka, Admin admin,
                             @Value("${hmap.replay-ref}") String ref) {
        this.db = db;
        this.redis = redis;
        this.publisher = new KafkaOrderEventPublisher(kafka, admin, OrderKafkaConfiguration.TOPIC);
        this.ref = ref;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        var payloads = db.queryForList("""
                SELECT f.payload FROM tb_order_dead_letter f
                JOIN tb_order_decision d ON f.order_id=d.order_id
                WHERE f.ref=? AND f.replayed_at IS NULL AND f.outcome='REVIEW'
                  AND f.reason IN ('TECHNICAL','ORDER_INSERT_FAILED') AND d.state='OPEN'
                  AND NOT EXISTS(SELECT 1 FROM tb_voucher_order o WHERE o.id=f.order_id)
                """, String.class, ref);
        if (payloads.size() != 1) {
            log.warn("REPLAY_SKIPPED 未找到符合重放条件的记录");
            return;
        }
        // 入库时已校验原 Key。按原消息字段重新构造同一分区键，绝不生成新订单号。
        OrderEvent event = VoucherOrderKafkaConsumer.parse(payloads.get(0));
        if (!event.userId().equals(redis.opsForValue().get(SECKILL_ACCEPTED_KEY + event.orderId()))) {
            log.warn("REPLAY_SKIPPED 无法核对受理人 ref={}", ref);
            return;
        }
        var receipt = publisher.publish(event).get(20, TimeUnit.SECONDS);
        // 回执与本地更新不在同一事务中。若中途宕机，仍由订单裁决和 S7 幂等兜底。
        db.update("UPDATE tb_order_dead_letter SET replayed_at=NOW(3) WHERE ref=? AND replayed_at IS NULL", ref);
        log.info("REPLAY_SENT ref={} messageId={} receipt={}", ref, event.messageId(), receipt);
    }
}
