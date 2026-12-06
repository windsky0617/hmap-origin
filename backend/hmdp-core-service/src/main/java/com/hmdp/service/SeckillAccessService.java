package com.hmdp.service;

import com.hmdp.enums.ErrorCode;
import com.hmdp.exception.BusinessException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class SeckillAccessService {
    private static final String TOKEN_TTL_SECONDS = "30";
    private static final DefaultRedisScript<Long> LIMIT = new DefaultRedisScript<>();

    static {
        LIMIT.setLocation(new ClassPathResource("seckill-rate-limit.lua"));
        LIMIT.setResultType(Long.class);
    }

    // 重复申请返回仍有效的资格，沿用其原到期时间。
    private static final DefaultRedisScript<String> ISSUE = new DefaultRedisScript<>("""
            local existing = redis.call('GET', KEYS[1])
            if existing then return existing end
            redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
            return ARGV[1]
            """, String.class);

    private static final DefaultRedisScript<Long> CONSUME = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;

    public SeckillAccessService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public String issue(long voucherId, long userId) {
        checkLimit("issue", voucherId, userId);
        String token = redis.execute(ISSUE, List.of(tokenKey(voucherId, userId)),
                UUID.randomUUID().toString(), TOKEN_TTL_SECONDS);
        if (token == null) {
            throw new IllegalStateException("未取得资格签发结果");
        }
        return token;
    }

    public void admitOrder(long voucherId, long userId, String token) {
        checkLimit("order", voucherId, userId);
        if (token == null || token.length() != 36) {
            throw new BusinessException(ErrorCode.SECKILL_TOKEN_INVALID);
        }
        Long consumed = redis.execute(CONSUME, List.of(tokenKey(voucherId, userId)), token);
        if (consumed == null) {
            throw new IllegalStateException("未取得资格消费结果");
        }
        if (consumed == 0) {
            throw new BusinessException(ErrorCode.SECKILL_TOKEN_INVALID);
        }
    }

    private void checkLimit(String scene, long voucherId, long userId) {
        String prefix = "seckill:limit:{" + scene + "}:";
        List<String> keys = List.of(prefix + "user:" + userId,
                prefix + "voucher:" + voucherId, prefix + "all");
        // 每个入口分别使用 10 秒窗口，额度依次为用户、活动、整个入口。
        Long result = redis.execute(LIMIT, keys, "3", "50", "100", "10");
        if (result == null) {
            throw new IllegalStateException("未取得秒杀限流结果");
        }
        switch (result.intValue()) {
            case 0 -> { }
            case 1 -> throw new BusinessException(ErrorCode.SECKILL_USER_LIMIT);
            case 2, 3 -> throw new BusinessException(ErrorCode.SECKILL_BUSY);
            default -> throw new IllegalStateException("秒杀限流返回未知结果");
        }
    }

    private String tokenKey(long voucherId, long userId) {
        return "seckill:access:" + voucherId + ":" + userId;
    }
}
