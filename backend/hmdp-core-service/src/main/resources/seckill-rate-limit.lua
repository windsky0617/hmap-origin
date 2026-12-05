---
--- Created by windsky
--- DateTime: 2026/12/5 21:57
---
-- KEYS 为用户、活动、入口的计数键。ARGV 为三个上限和窗口秒数。
-- 先检查所有额度，有一项已满就返回它的序号。
for i = 1, #KEYS do
    local used = tonumber(redis.call('GET', KEYS[i]) or '0')
    if used >= tonumber(ARGV[i]) then
        return i
    end
end

-- 每个键从第一次放行开始计时，后续请求不会延长窗口。
for i = 1, #KEYS do
    local used = redis.call('INCR', KEYS[i])
    if used == 1 then
        redis.call('EXPIRE', KEYS[i], ARGV[4])
    end
end
return 0

