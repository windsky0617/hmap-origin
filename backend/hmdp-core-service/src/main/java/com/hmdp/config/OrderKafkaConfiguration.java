package com.hmdp.config;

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
    public static final String WRITER_GROUP = "hmap-origin.dev.order-writer.v1";

    @Bean(destroyMethod = "close")
    Admin orderKafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    @Bean
    OrderRelayWorker orderRelayWorker(StringRedisTemplate redis, KafkaTemplate<String, String> template,
                                      Admin admin) throws Exception {
        // 只检查已准备好的专用资源，禁止在应用启动时重建消费组或猜测历史起点。
        var groups = redis.opsForStream().groups(STREAM);
        if (groups == null || groups.stream().noneMatch(g -> RELAY_GROUP.equals(g.groupName()))) {
            throw new IllegalStateException("缺少订单中继消费组 " + RELAY_GROUP);
        }

        TopicDescription topic = admin.describeTopics(List.of(TOPIC))
                .allTopicNames().get(6, TimeUnit.SECONDS).get(TOPIC);
        // S8.2 发布器针对本地单 Broker 校验 3 分区、每分区 1 副本。
        if (topic == null || topic.partitions().size() != 3
                || topic.partitions().stream().anyMatch(p -> p.leader() == null
                || p.replicas().size() != 1 || p.isr().isEmpty())) {
            throw new IllegalStateException("请检查订单主题的分区、副本和可用性 " + TOPIC);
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
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(1);
        factory.setMissingTopicsFatal(true);
        var properties = factory.getContainerProperties();
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setSyncCommits(true);

        // S8.4 前没有持久失败处理。遇到坏消息宁可阻塞，也不允许默认恢复器记录后跳过。
        var handler = new DefaultErrorHandler((record, cause) -> {
            throw new IllegalStateException("订单未处理，禁止跳过位点 " + record.topic()
                    + "-" + record.partition() + "@" + record.offset(), cause);
        }, new FixedBackOff(3000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(Exception.class, true), true);
        handler.setAckAfterHandle(false);
        handler.setCommitRecovered(false);
        factory.setCommonErrorHandler(handler);
        return factory;
    }
}
