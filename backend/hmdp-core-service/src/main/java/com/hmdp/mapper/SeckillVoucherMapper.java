package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.entity.SeckillVoucher;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

public interface SeckillVoucherMapper extends BaseMapper<SeckillVoucher> {

    // SELECT 列与 record 构造参数按相同顺序声明。
    //声明了这行数据在 Java 里的形状
    record Activity(Integer status, Long beginMillis, Long endMillis, Integer stock) {
    }

    @Select("""
            SELECT v.status AS status,
                   CAST(UNIX_TIMESTAMP(s.begin_time) * 1000 AS SIGNED) AS beginMillis,
                   CAST(UNIX_TIMESTAMP(s.end_time) * 1000 AS SIGNED) AS endMillis,
                   s.stock AS stock
            FROM tb_seckill_voucher s
            JOIN tb_voucher v ON v.id = s.voucher_id
            WHERE s.voucher_id = #{voucherId} AND v.type = 1
            """)
    Activity findActivity(@Param("voucherId") Long voucherId);
}