package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillAccessService;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.constraints.Positive;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/voucher-order")
public class VoucherOrderController {

    @Resource
    private IVoucherOrderService voucherOrderService;
    @Resource
    private SeckillAccessService accessService;

    @PostMapping("/seckill/token/{id}")
    public Result issueToken(@Positive(message = "优惠券ID必须大于0")
                             @PathVariable("id") Long voucherId) {
        return Result.ok(accessService.issue(voucherId, UserHolder.getUser().getId()));
    }

    @PostMapping("/seckill/{id}")
    public Result seckillVoucher(
            @Positive(message = "优惠券ID必须大于0") @PathVariable("id") Long voucherId,
            @RequestHeader(name = "X-Seckill-Token", required = false) String accessToken) {
        accessService.admitOrder(voucherId, UserHolder.getUser().getId(), accessToken);
        Result result = voucherOrderService.seckillVoucher(voucherId);

        // 在 JSON 序列化之前转换，避免前端解析长订单号时丢失精度。
        if (Boolean.TRUE.equals(result.getSuccess()) && result.getData() instanceof Long orderId) {
            result.setData(Long.toString(orderId));
        }
        return result;
    }

    @GetMapping("/result/{orderId}")
    public Result queryOrderResult(
            @Positive(message = "订单ID必须大于0") @PathVariable("orderId") Long orderId,
            HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-store");
        return voucherOrderService.queryOrderResult(orderId);
    }
}
