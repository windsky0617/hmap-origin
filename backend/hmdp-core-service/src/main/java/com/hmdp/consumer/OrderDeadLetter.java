package com.hmdp.consumer;

import com.hmdp.config.OrderKafkaConfiguration;
import com.hmdp.dto.OrderEvent;
import com.hmdp.exception.OrderWriteException;
import com.hmdp.service.OrderDecisionService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import static com.hmdp.config.OrderKafkaConfiguration.*;

@Component
@Profile(OrderKafkaConfiguration.PROFILE)
public class OrderDeadLetter {
    private static final Logger log = LoggerFactory.getLogger(OrderDeadLetter.class);
    private static final String OFFSET = "hmap-source-offset";
    private static final String REASON = "hmap-failure-reason";
    private final KafkaTemplate<String, String> kafka;
    private final OrderDecisionService decisions;

    public OrderDeadLetter(KafkaTemplate<String, String> kafka, OrderDecisionService decisions) {
        this.kafka = kafka;
        this.decisions = decisions;
    }

    public static class BadEvent extends IllegalArgumentException {
        public BadEvent(Throwable cause) {
            super("订单消息契约错误", cause);
        }
    }

    public static String reason(Exception failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof BadEvent) return "INVALID_EVENT";
            if (t instanceof OrderWriteException e) return e.getReason().name();
        }
        return "TECHNICAL";
    }

    public static boolean permanent(Exception failure) {
        return switch (reason(failure)) {
            case "INVALID_EVENT", "ORDER_ID_CONFLICT", "ALREADY_PURCHASED" -> true;
            default -> false;
        };
    }

    // 只连接这一个源主题。原分区原样写入同分区的死信主题，重新生成可信头部。
    public void publish(ConsumerRecord<?, ?> record, Exception failure) {
        if (!TOPIC.equals(record.topic())) throw new IllegalStateException("未知来源");
        String code = reason(failure);
        var out = new ProducerRecord<>(DLT, record.partition(),
                (String) record.key(), (String) record.value());
        out.headers().add(OFFSET, Long.toString(record.offset()).getBytes(StandardCharsets.US_ASCII));
        out.headers().add(REASON, code.getBytes(StandardCharsets.US_ASCII));
        try {
            var m = kafka.send(out).get(20, TimeUnit.SECONDS).getRecordMetadata();
            if (!DLT.equals(m.topic()) || m.partition() != record.partition() || m.offset() < 0) {
                throw new IllegalStateException("死信位置异常");
            }
            log.warn("DLT_CONFIRMED ref={}:{}:{} reason={} dltOffset={}",
                    TOPIC, record.partition(), record.offset(), code, m.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("死信发送被中断，保留原位点", e);
        } catch (Exception e) {
            throw new IllegalStateException("死信发送未确认，保留原位点", e);
        }
    }

    @KafkaListener(id = "orderDltWriter", topics = DLT, groupId = DLT_GROUP,
            containerFactory = "orderDltContainerFactory")
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String source = header(record, OFFSET);
        String code = header(record, REASON);
        boolean valid = source.matches("0|[1-9][0-9]{0,18}") && switch (code) {
            case "TECHNICAL", "ORDER_ID_CONFLICT", "ALREADY_PURCHASED", "INVALID_EVENT",
                 "STOCK_UPDATE_FAILED", "ORDER_INSERT_FAILED" -> true;
            default -> false;
        };
        String ref = valid ? TOPIC + ":" + record.partition() + ":" + source
                : DLT + ":" + record.partition() + ":" + record.offset();
        OrderEvent event = null;
        if (valid && !"INVALID_EVENT".equals(code)) {
            try {
                event = VoucherOrderKafkaConsumer.decode(record.key(), record.value());
            } catch (BadEvent ex) {
                code = "INVALID_EVENT";
            }
        }
        String result = decisions.record(ref, record.partition(), record.offset(),
                valid ? code : "BAD_HEADERS", event, record.value());
        log.info("DLT_RECORDED ref={} outcome={}", ref, result);
        ack.acknowledge();
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        var headers = record.headers().headers(name).iterator();
        if (!headers.hasNext()) return "";
        Header h = headers.next();
        return headers.hasNext() || h.value() == null || h.value().length > 40
                ? "" : new String(h.value(), StandardCharsets.US_ASCII);
    }
}
