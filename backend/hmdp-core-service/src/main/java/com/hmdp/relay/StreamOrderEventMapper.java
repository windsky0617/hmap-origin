package com.hmdp.relay;

import com.hmdp.dto.OrderEvent;

import java.util.Map;

/** 只接受当前 seckill.lua 写入的预扣流水。缺失字段不能用当前时间、随机数或默认库存填补。 */
public final class StreamOrderEventMapper {
    private StreamOrderEventMapper() {
    }

    public static OrderEvent from(Map<String, String> fields) {
        if (!"DEDUCT".equals(fields.get("logType"))) {
            throw new IllegalArgumentException("只支持 DEDUCT 流水");
        }
        return OrderEvent.accepted(
                required(fields, "id"),
                required(fields, "userId"),
                required(fields, "voucherId"),
                Long.parseLong(required(fields, "ts")),
                Integer.parseInt(required(fields, "beforeQty")),
                Integer.parseInt(required(fields, "changeQty")),
                Integer.parseInt(required(fields, "afterQty")));
    }

    private static String required(Map<String, String> fields, String name) {
        String value = fields.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("缺少流水字段 " + name);
        }
        return value;
    }
}
