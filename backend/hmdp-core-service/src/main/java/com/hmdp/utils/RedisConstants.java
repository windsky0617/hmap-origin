package com.hmdp.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Long LOGIN_USER_TTL = 36000L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";
    public static final String CACHE_SHOP_LOGICAL_KEY = "cache:shop:logical:v1:";//逻辑过期缓存的版本前缀

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    // 现有订单流以完整名称计算槽号，库存和购买集合使用相同的哈希标签。
    public static final String SECKILL_STREAM = "stream.orders";
    private static final String SECKILL_TAG = "{" + SECKILL_STREAM + "}:";
    public static final String SECKILL_STOCK_KEY = "seckill:stock:" + SECKILL_TAG;
    public static final String SECKILL_ORDER_KEY = "seckill:order:" + SECKILL_TAG;
    public static final String SECKILL_ACCEPTED_KEY = "seckill:accepted:" + SECKILL_TAG;

    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";
}
