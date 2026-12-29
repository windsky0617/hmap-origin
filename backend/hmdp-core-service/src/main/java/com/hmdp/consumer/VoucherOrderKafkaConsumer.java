package com.hmdp.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;
import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.dto.OrderEvent;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** 由 OrderKafkaConfiguration 注册，保持同步调用，异常交给监听容器处理。 */
public final class VoucherOrderKafkaConsumer {
    private static final Logger log = LoggerFactory.getLogger(VoucherOrderKafkaConsumer.class);
    private static final ObjectReader READER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .withCoercionConfig(LogicalType.Textual, cfg -> {
                cfg.setCoercion(CoercionInputShape.Integer, CoercionAction.Fail);
                cfg.setCoercion(CoercionInputShape.Float, CoercionAction.Fail);
                cfg.setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail);
            })
            .build()
            .readerFor(OrderEvent.class);

    private final IVoucherOrderService orders;

    public VoucherOrderKafkaConsumer(IVoucherOrderService orders) {
        this.orders = orders;
    }

    static OrderEvent parse(String body) {
        if (body == null) throw new OrderDeadLetter.BadEvent(null);
        try {
            OrderEvent event = READER.readValue(body);
            if (event == null) throw new OrderDeadLetter.BadEvent(null);
            return event;
        } catch (JsonProcessingException e) {
            throw new OrderDeadLetter.BadEvent(e);
        }
    }

    static OrderEvent decode(String key, String body) {
        OrderEvent event = parse(body);
        if (!event.partitionKey().equals(key)) throw new OrderDeadLetter.BadEvent(null);
        return event;
    }

    @KafkaListener(id = "voucherOrderWriter",
            topics = OrderKafkaConfiguration.TOPIC,
            groupId = OrderKafkaConfiguration.WRITER_GROUP,
            containerFactory = "orderKafkaListenerContainerFactory")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        if (!OrderKafkaConfiguration.TOPIC.equals(record.topic())) {
            throw new OrderDeadLetter.BadEvent(null);
        }
        OrderEvent event = decode(record.key(), record.value());

        VoucherOrder order = new VoucherOrder()
                .setId(Long.valueOf(event.orderId()))
                .setUserId(Long.valueOf(event.userId()))
                .setVoucherId(Long.valueOf(event.voucherId()));

        // 返回也可能表示拦截了已判失败的迟到事件，因此日志只记已处理。
        orders.createVoucherOrder(order);
        log.info("ORDER_HANDLED messageId={} partition={} offset={}",
                event.messageId(), record.partition(), record.offset());

        // 禁止放到 finally 中。提交失败或结果未知时，允许由同一组重放。
        ack.acknowledge();
        log.info("ORDER_ACK_RETURNED messageId={} partition={} nextOffset={}",
                event.messageId(), record.partition(), record.offset() + 1);
    }
}
