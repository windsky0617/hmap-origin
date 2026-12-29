package com.hmdp.config;

import com.hmdp.consumer.OrderDeadLetter;
import com.hmdp.consumer.VoucherOrderKafkaConsumer;
import com.hmdp.relay.KafkaOrderEventPublisher;
import com.hmdp.relay.OrderRelayWorker;
import com.hmdp.relay.RedisOrderStream;
import com.hmdp.relay.VoucherOrderRelay;
import com.hmdp.service.IVoucherOrderService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Configuration(proxyBeanMethods = false)
@Profile(OrderKafkaConfiguration.PROFILE)
public class OrderKafkaConfiguration {
    public static final String PROFILE = "order-kafka";
    public static final String STREAM = "hmap-origin:order-relay:{stream.orders}:v1";
    public static final String RELAY_GROUP = "hmap-origin-order-relay-v1";
    public static final String TOPIC = "hmap-origin.dev.order-accepted.v1";
    public static final String DLT = TOPIC + ".dlt";
    public static final String DLT_GROUP = "hmap-origin.dev.order-dlt-writer.v1";
    public static final String WRITER_GROUP = "hmap-origin.dev.order-writer.v1";

    @Bean(destroyMethod = "close")
    Admin orderKafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    @Bean
    OrderRelayWorker orderRelayWorker(StringRedisTemplate redis, KafkaTemplate<String, String> template,
                                      Admin admin, JdbcTemplate db) throws Exception {
        // 只读预检。SQL 迁移始终由开发者单独执行。
        db.queryForList("SELECT order_id,user_id,voucher_id,state,reason,failure_ref,compensation_state FROM tb_order_decision LIMIT 0");
        db.queryForList("SELECT ref,dlt_partition,dlt_offset,order_id,reason,outcome,payload,replayed_at FROM tb_order_dead_letter LIMIT 0");
        db.queryForList("SELECT purchase_guard FROM tb_voucher_order LIMIT 0");
        // 只检查已准备好的专用资源，禁止在应用启动时重建消费组或猜测历史起点。
        var groups = redis.opsForStream().groups(STREAM);
        if (groups == null || groups.stream().noneMatch(g -> RELAY_GROUP.equals(g.groupName()))) {
            throw new IllegalStateException("缺少订单中继消费组 " + RELAY_GROUP);
        }

        var topics = admin.describeTopics(List.of(TOPIC, DLT))
                .allTopicNames().get(6, TimeUnit.SECONDS);
        for (String name : List.of(TOPIC, DLT)) {
            TopicDescription topic = topics.get(name);
            if (topic == null || topic.partitions().size() != 3
                    || topic.partitions().stream().anyMatch(p -> p.leader() == null
                    || p.replicas().size() != 1 || p.isr().isEmpty())) {
                throw new IllegalStateException("请检查本地主题的三个分区及单副本配置 " + name);
            }
        }

        RedisOrderStream source = new RedisOrderStream(redis, STREAM, RELAY_GROUP);
        KafkaOrderEventPublisher publisher = new KafkaOrderEventPublisher(template, admin, TOPIC);
        return new OrderRelayWorker(new VoucherOrderRelay(source, publisher));
    }

    @Bean
    VoucherOrderKafkaConsumer voucherOrderKafkaConsumer(IVoucherOrderService orders) {
        return new VoucherOrderKafkaConsumer(orders);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> orderKafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory, OrderDeadLetter deadLetter) {
        var factory = baseFactory(consumerFactory);
        var handler = new DefaultErrorHandler(deadLetter::publish, new FixedBackOff(1500L, 2L));
        handler.setClassifications(Map.of(Exception.class, true), true);
        handler.setBackOffFunction((record, ex) -> OrderDeadLetter.permanent(ex)
                ? new FixedBackOff(0L, 0L) : new FixedBackOff(1500L, 2L));
        handler.setResetStateOnExceptionChange(false);
        handler.setAckAfterHandle(false);
        // 只有 publish 正常返回，恢复器才能越过这条源记录。
        handler.setCommitRecovered(true);
        factory.setCommonErrorHandler(handler);
        return factory;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> orderDltContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = baseFactory(consumerFactory);
        // DLT 记录已有独立去处。持久化不可用时留在 DLT，不循环再发 DLT。
        var handler = new DefaultErrorHandler((record, ex) -> {
            throw new IllegalStateException("死信未持久化，不允许跳过", ex);
        }, new FixedBackOff(5000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(Exception.class, true), true);
        handler.setAckAfterHandle(false);
        handler.setCommitRecovered(false);
        factory.setCommonErrorHandler(handler);
        return factory;
    }

    private ConcurrentKafkaListenerContainerFactory<String, String> baseFactory(
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(1);
        factory.setMissingTopicsFatal(true);
        var properties = factory.getContainerProperties();
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setSyncCommits(true);

        return factory;
    }
}
