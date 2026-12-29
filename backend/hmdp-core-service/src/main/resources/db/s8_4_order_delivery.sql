-- 在应用实际连接的 MySQL 库中单独执行一次。沿用 S7 的 purchase_guard 和联合唯一索引。
-- 所有参与裁决的表使用同一个 InnoDB 主库。不要导入整库，不自动回填既有订单。
CREATE TABLE tb_order_decision (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NULL,
    voucher_id BIGINT NULL,
    state VARCHAR(16) NOT NULL DEFAULT 'OPEN',
    reason VARCHAR(40) NULL,
    failure_ref VARCHAR(160) NULL,
    compensation_state VARCHAR(16) NOT NULL DEFAULT 'NONE',
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    KEY idx_compensation (compensation_state, updated_at),
    KEY idx_owner (user_id, state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ref 为原主题:分区:位点。没有可信来源时退回到死信主题的实际位置。
-- 只保存通过契约检查的原始 JSON。坏消息原文保留于 DLT，不把内容和异常堆栈返回给用户。
CREATE TABLE tb_order_dead_letter (
    ref VARCHAR(160) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    dlt_partition INT NOT NULL,
    dlt_offset BIGINT NOT NULL,
    order_id BIGINT NULL,
    reason VARCHAR(40) NOT NULL,
    outcome VARCHAR(32) NOT NULL,
    payload MEDIUMTEXT NULL,
    replayed_at DATETIME(3) NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_order (order_id),
    KEY idx_pending (outcome, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
