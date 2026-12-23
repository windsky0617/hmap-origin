package com.hmdp.exception;

/** 后台落库失败原因，供消息消费者识别和记录。 */
public class OrderWriteException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    public enum Reason {
        ORDER_ID_CONFLICT,
        ALREADY_PURCHASED,
        STOCK_UPDATE_FAILED,
        ORDER_INSERT_FAILED
    }

    private final Reason reason;

    public OrderWriteException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason getReason() {
        return reason;
    }
}