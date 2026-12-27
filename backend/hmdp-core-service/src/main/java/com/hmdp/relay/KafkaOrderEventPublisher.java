package com.hmdp.relay;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.OrderEvent;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class KafkaOrderEventPublisher implements OrderEventPublisher {
    // 与 S8.1 一样，独立于 HTTP 对 Long 类型的全局字符串序列化配置。
    private final ObjectMapper json = new ObjectMapper();
    private final KafkaTemplate<String, String> template;
    private final Admin admin;
    private final String topic;

    public KafkaOrderEventPublisher(KafkaTemplate<String, String> template, Admin admin, String topic) {
        this.template = template;
        this.admin = admin;
        this.topic = topic;
    }

    @Override
    public CompletableFuture<Receipt> publish(OrderEvent event) {
        try {
            // 共享开发 Broker 开启了自动建主题。实验中每次发送前先检查主题。
            TopicDescription description = admin.describeTopics(List.of(topic))
                    .allTopicNames().get(6, TimeUnit.SECONDS).get(topic);
            if (description == null || description.partitions().size() != 3
                    || description.partitions().stream().anyMatch(p -> p.leader() == null
                    || p.replicas().size() != 1 || p.isr().isEmpty())) {
                throw new IllegalStateException("实验主题应有 3 个分区，各有 1 个可用副本");
            }

            String body = json.writeValueAsString(event);
            return template.send(topic, event.partitionKey(), body).thenApply(result -> {
                // 回调只转换结果。Redis 网络调用交给 Relay 线程处理。
                RecordMetadata metadata = result.getRecordMetadata();
                if (!topic.equals(metadata.topic()) || metadata.partition() < 0 || metadata.offset() < 0) {
                    throw new IllegalStateException("Kafka 未返回可核对的消息位置");
                }
                return new Receipt(metadata.topic(), metadata.partition(), metadata.offset());
            });
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return CompletableFuture.failedFuture(ex);
        } catch (JsonProcessingException | ExecutionException | TimeoutException | RuntimeException ex) {
            // 包括 JSON 编码错误、主题检查失败及 send 返回 Future 之前的同步异常。
            return CompletableFuture.failedFuture(ex);
        }
    }
}
