package com.hmap.relaylab;

import com.hmdp.relay.KafkaOrderEventPublisher;
import com.hmdp.relay.OrderEventPublisher;
import com.hmdp.relay.RedisOrderStream;
import com.hmdp.relay.VoucherOrderRelay;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * 仅通过 IDEA 单独启动。没有业务包扫描、Web 服务、MySQL 或订单消费者。
 * 固定实验名称，避免启动参数误指向真实订单流或 S8.1 验证主题。
 */
@Configuration(proxyBeanMethods = false)
@ImportAutoConfiguration({RedisAutoConfiguration.class, KafkaAutoConfiguration.class})
public class OrderRelayLab {
    private static final String STREAM = "hmap-origin:dev:s82:{relay}:orders";
    private static final String GROUP = "hmap-origin-s82-relay-v1";
    private static final String TOPIC = "hmap-origin.dev.order-relay-lab.v1";

    public static void main(String[] args) {
        if (args.length != 1 || !"--relay-lab".equals(args[0])) {
            throw new IllegalArgumentException("请使用独立运行配置，程序参数为 --relay-lab");
        }
        try (var context = new SpringApplicationBuilder(OrderRelayLab.class)
                .web(WebApplicationType.NONE)
                .run("--spring.config.location=classpath:/kafka-relay-lab.yaml")) {
            context.getBean(VoucherOrderRelay.class).run();
        }
    }

    @Bean(destroyMethod = "close")
    Admin relayAdmin(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    @Bean
    OrderEventPublisher publisher(KafkaTemplate<String, String> template, Admin admin) {
        return new KafkaOrderEventPublisher(template, admin, TOPIC);
    }

    @Bean(destroyMethod = "stop")
    VoucherOrderRelay relay(StringRedisTemplate redis, OrderEventPublisher publisher) {
        return new VoucherOrderRelay(new RedisOrderStream(redis, STREAM, GROUP), publisher);
    }
}
