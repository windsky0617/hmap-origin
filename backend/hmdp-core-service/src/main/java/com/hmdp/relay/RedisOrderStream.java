package com.hmdp.relay;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** 单个 Relay 实例独占。每次只取一条，避免批内排队太久导致后续记录被抢先接管。 */
public final class RedisOrderStream {
    private static final Logger log = LoggerFactory.getLogger(RedisOrderStream.class);
    private static final Duration MIN_IDLE = Duration.ofSeconds(60);

    // Redis 7.x 的第三项包含被裁剪或删除的待确认 ID。转成扁平字符串列表方便反序列化。
    // 返回顺序为 下一页游标、缺失 ID 清单、消息 ID、若干对字段名和字段值。无消息时仅返回前两项。
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> CLAIM_ONE = new DefaultRedisScript<>("""
            local page = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2],
                                    ARGV[3], ARGV[4], 'COUNT', 1)
            local result = {page[1], table.concat(page[3] or {}, ',')}
            local entry = page[2][1]
            if entry then
                result[3] = entry[1]
                for _, value in ipairs(entry[2]) do
                    result[#result + 1] = value
                end
            end
            return result
            """, List.class);

    // 原生 XACK 不校验消费者名称。把查归属和确认放进同一段 Lua，避免检查后又被接管。
    private static final DefaultRedisScript<Long> ACK_IF_OWNER = new DefaultRedisScript<>("""
            local rows = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
            if #rows == 0 then return 0 end
            if rows[1][2] ~= ARGV[3] then return -1 end
            return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
            """, Long.class);

    public record Entry(String streamId, Map<String, String> fields) {
    }

    private final StringRedisTemplate redis;
    private final StreamOperations<String, String, String> operations;
    private final String stream;
    private final String group;
    private final String consumer = "relay-" + UUID.randomUUID();
    private String cursor = "0-0";

    public RedisOrderStream(StringRedisTemplate redis, String stream, String group) {
        this.redis = redis;
        this.operations = redis.opsForStream();
        this.stream = stream;
        this.group = group;
        log.info("RELAY_SOURCE stream={} group={} consumer={} minIdleMs={}",
                stream, group, consumer, MIN_IDLE.toMillis());
    }

    @SuppressWarnings("unchecked")
    public Entry readNew() {
        List<MapRecord<String, String, String>> records = operations.read(
                Consumer.from(group, consumer),
                StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
                StreamOffset.create(stream, ReadOffset.lastConsumed()));
        if (records == null || records.isEmpty()) {
            return null;
        }
        MapRecord<String, String, String> record = records.get(0);
        return new Entry(record.getId().getValue(), record.getValue());
    }

    public Entry claimIdle() {
        List<?> page = redis.execute(CLAIM_ONE, List.of(stream),
                group, consumer, Long.toString(MIN_IDLE.toMillis()), cursor);
        if (page == null || page.size() < 2) {
            throw new IllegalStateException("XAUTOCLAIM 未返回有效游标");
        }
        // 空页也必须保存下一页游标。返回 0-0 时，下轮重新从头检查。
        cursor = (String) page.get(0);
        String missing = (String) page.get(1);
        if (!missing.isEmpty()) {
            log.error("STREAM_DATA_MISSING stream={} group={} ids={}", stream, group, missing);
        }
        if (page.size() == 2) {
            return null;
        }
        if (page.size() < 5 || (page.size() - 3) % 2 != 0) {
            throw new IllegalStateException("待确认消息的字段格式异常");
        }
        Map<String, String> fields = new HashMap<>();
        for (int i = 3; i < page.size(); i += 2) {
            fields.put((String) page.get(i), (String) page.get(i + 1));
        }
        return new Entry((String) page.get(2), fields);
    }

    public long acknowledgeIfOwner(String streamId) {
        Long result = redis.execute(ACK_IF_OWNER, List.of(stream), group, streamId, consumer);
        if (result == null) {
            throw new IllegalStateException("Redis 未返回确认结果");
        }
        return result;
    }
}
