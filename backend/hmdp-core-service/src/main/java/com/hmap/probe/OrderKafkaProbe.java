package com.hmap.probe;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.hmdp.dto.OrderEvent;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 仅供 IDEA 单独运行。位于 com.hmdp 的扫描范围之外。
 * 不扫描业务 Bean，不创建 Topic，不访问 Redis 或 MySQL。
 */
@Configuration(proxyBeanMethods = false)
@ImportAutoConfiguration(KafkaAutoConfiguration.class)
public class OrderKafkaProbe {
    private static final String TOPIC = "hmap-origin.dev.order-probe.v1";
    private static final String GROUP = "hmap-origin.dev.order-probe-reader.v1";
    private static final String LISTENER = "orderProbeListener";

    private final ObjectMapper json = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .build();

    private final CompletableFuture<OrderEvent> received = new CompletableFuture<>();
    private volatile RecordMetadata target;
    private volatile OrderEvent expected;

    public static void main(String[] args) {
        if (args.length != 1 || !"--send".equals(args[0])) {
            throw new IllegalArgumentException("仅在独立验证时传入程序参数 --send");
        }
        // 固定独立配置文件。ApplicationRunner 执行完毕后关闭上下文及客户端。
        try (var context = new SpringApplicationBuilder(OrderKafkaProbe.class)
                .web(WebApplicationType.NONE)
                .run("--spring.config.location=classpath:/kafka-probe.yaml")) {
            System.out.println("PROBE_OK " + context.getId());
        }
    }

    @Bean
    CommonErrorHandler stopOnError() {
        return new CommonContainerStoppingErrorHandler();
    }

    @Bean
    ApplicationRunner roundTrip(KafkaAdmin kafkaAdmin, KafkaTemplate<String, String> template,
                                KafkaListenerEndpointRegistry registry) {
        return args -> {
            try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
                verifyTopic(admin);
                MessageListenerContainer listener = Objects.requireNonNull(
                        registry.getListenerContainer(LISTENER), "验证监听器未注册");

                // 仅用于隔离的样例消息。业务订单必须使用原始订单号和预扣时间。
                long now = System.currentTimeMillis();
                expected = OrderEvent.accepted(Long.toString(now), "42", "101", now, 5, 1, 4);
                String body = json.writeValueAsString(expected);
                CompletableFuture<SendResult<String, String>> sending =
                        template.send(TOPIC, expected.partitionKey(), body);
                target = sending.get(40, TimeUnit.SECONDS).getRecordMetadata();
                System.out.printf("SENT messageId=%s topic=%s partition=%d offset=%d%n",
                        expected.messageId(), target.topic(), target.partition(), target.offset());

                // 故意先发送再启动监听器，演示新组从 earliest 读取已写入的消息。
                listener.start();
                try {
                    OrderEvent actual = received.get(45, TimeUnit.SECONDS);
                    TopicPartition partition = new TopicPartition(TOPIC, target.partition());
                    OffsetAndMetadata committed = admin.listConsumerGroupOffsets(GROUP)
                            .partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS).get(partition);
                    if (committed == null || committed.offset() != target.offset() + 1) {
                        throw new IllegalStateException("消费位点不匹配，请检查同组是否有其他实例");
                    }
                    System.out.printf("COMMITTED messageId=%s group=%s partition=%d nextOffset=%d%n",
                            actual.messageId(), GROUP, target.partition(), committed.offset());
                } finally {
                    listener.stop();
                }
            }
        };
    }

    private void verifyTopic(Admin admin) throws Exception {
        TopicDescription topic = admin.describeTopics(List.of(TOPIC))
                .allTopicNames().get(15, TimeUnit.SECONDS).get(TOPIC);
        if (topic == null || topic.partitions().size() != 3
                || topic.partitions().stream().anyMatch(p -> p.replicas().size() != 1
                || p.leader() == null || p.isr().isEmpty())) {
            throw new IllegalStateException("请检查验证主题的 3 个分区、单副本及 Leader 状态");
        }
    }

    @KafkaListener(id = LISTENER, topics = TOPIC, groupId = GROUP, autoStartup = "false")
    public void receive(ConsumerRecord<String, String> record, Acknowledgment ack) throws Exception {
        try {
            OrderEvent event = json.readValue(record.value(), OrderEvent.class);
            if (!event.partitionKey().equals(record.key())) {
                throw new IllegalArgumentException("分区键与消息不一致");
            }
            boolean current = target.topic().equals(record.topic())
                    && target.partition() == record.partition() && target.offset() == record.offset();
            if (current && !expected.equals(event)) {
                throw new IllegalArgumentException("收发事件内容不一致");
            }
            // 仅确认已校验的样例。旧样例可推进位点，但不能使本轮通过。
            ack.acknowledge();
            System.out.printf("RECEIVED messageId=%s key=%s partition=%d offset=%d current=%s%n",
                    event.messageId(), record.key(), record.partition(), record.offset(), current);
            if (current) {
                received.complete(event);
            }
        } catch (Exception failure) {
            received.completeExceptionally(failure);
            throw failure;
        }
    }
}
