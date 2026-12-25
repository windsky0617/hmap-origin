package com.hmdp.dto;

/**
 * 秒杀订单已受理事件 v1。只描述预扣事实，不代表数据库已经创建订单。
 * ID 使用十进制字符串，时间使用 Redis 预扣时的 Unix 毫秒数。
 */
public record OrderEvent(
        int schemaVersion,
        String messageId,
        String requestId,
        String orderId,
        String userId,
        String voucherId,
        String traceId,
        String eventType,
        long occurredAt,
        int beforeQty,
        int changeQty,
        int afterQty
) {
    public static final String TYPE = "ORDER_ACCEPTED";

    public OrderEvent {
        if (schemaVersion != 1 || !TYPE.equals(eventType)) {
            throw new IllegalArgumentException("不支持的事件版本或类型");
        }
        checkId("orderId", orderId);
        checkId("userId", userId);
        checkId("voucherId", voucherId);
        if (!(TYPE + ":" + orderId).equals(messageId)) {
            throw new IllegalArgumentException("messageId 与事件类型、订单号不一致");
        }
        if (requestId == null || requestId.isBlank()
                || traceId == null || traceId.isBlank()) {
            throw new IllegalArgumentException("缺少请求或追踪标识");
        }
        if (occurredAt <= 0 || beforeQty < 1
                || changeQty != 1 || afterQty != beforeQty - 1) {
            throw new IllegalArgumentException("预扣时间或库存变化不合法");
        }
    }

    // 当前流没有独立的请求号和追踪号，按同一笔受理生成稳定的关联标识。
    public static OrderEvent accepted(String orderId, String userId,
                                      String voucherId, long occurredAt,
                                      int beforeQty, int changeQty, int afterQty) {
        return new OrderEvent(
                1,
                TYPE + ":" + orderId,
                "request:" + orderId,
                orderId,
                userId,
                voucherId,
                "trace:" + orderId,
                TYPE,
                occurredAt,
                beforeQty,
                changeQty,
                afterQty
        );
    }

    public String partitionKey() {
        return userId + ":" + voucherId;
    }

    private static void checkId(String name, String value) {
        if (value == null || !value.matches("[1-9][0-9]{0,18}")) {
            throw new IllegalArgumentException(
                    name + " 必须是正整数的十进制字符串"
            );
        }
        try {
            Long.parseLong(value);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(
                    name + " 超出 Java long 范围", ex
            );
        }
    }
}