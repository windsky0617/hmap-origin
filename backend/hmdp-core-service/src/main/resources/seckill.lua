-- KEYS: 库存、已购用户集合、订单 Stream、该订单的受理记录
-- ARGV: 券 ID、用户 ID、订单 ID、起止毫秒、活动状态、数据库库存快照
redis.replicate_commands() -- 告诉 Redis：如果这段 Lua 改了数据，就把实际执行的写命令同步给副本
local stockKey, buyerKey, streamKey = KEYS[1], KEYS[2], KEYS[3]
local acceptedKey = KEYS[4]
local voucherId, userId, orderId = ARGV[1], ARGV[2], ARGV[3]
local beginMillis, endMillis = tonumber(ARGV[4]), tonumber(ARGV[5])
local status, dbStock = tonumber(ARGV[6]), tonumber(ARGV[7])

--1.先检查券的时间是否合规
if not beginMillis or not endMillis or endMillis < beginMillis or not dbStock then
    return 10990
end
if status == 2 then return 10011 end
if status == 3 then return 10012 end
if status ~= 1 then return 10990 end

--2.用 Redis 此刻的时间判断活动窗口
local clock = redis.call('TIME')
local nowMillis = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
if nowMillis < beginMillis then return 10002 end
if nowMillis > endMillis then return 10003 end

--3.读 Redis 库存，区分“没准备好”和“卖完了”
local stockType = redis.call('TYPE', stockKey).ok
if stockType == 'none' then return 10004 end
if stockType ~= 'string' then return 10990 end
local rawStock = redis.call('GET', stockKey)
-- 项目使用 MySQL INT 库存。先确认是 Redis 能递减的规范十进制整数。
if rawStock ~= '0' and not string.match(rawStock, '^[1-9]%d*$') then
    return 10990
end
local stock = tonumber(rawStock) --字符串库存转为数字
if not stock or stock > 2147483647 or dbStock < 0 then return 10990 end
if stock == 0 or dbStock == 0 then return 10005 end

--4.检查用户有没有买过，以及消息能不能写到正确类型的键
local buyerType = redis.call('TYPE', buyerKey).ok
if buyerType ~= 'none' and buyerType ~= 'set' then return 10990 end
if redis.call('SISMEMBER', buyerKey, userId) == 1 then return 10006 end
local streamType = redis.call('TYPE', streamKey).ok
if streamType ~= 'none' and streamType ~= 'stream' then return 10990 end

-- 先检查受理键，避免覆盖已有订单的归属。四个键必须处于同一槽。
if not acceptedKey or redis.call('EXISTS', acceptedKey) == 1 then return 10990 end

-- 这三个字段供消费者创建订单。流水的数量取自本次 Redis 预扣。
local afterQty = redis.call('DECR', stockKey)
redis.call('SADD', buyerKey, userId)
redis.call('XADD', streamKey, '*',
    'userId', userId, 'voucherId', voucherId, 'id', orderId,
    'logType', 'DEDUCT', 'ts', tostring(nowMillis),
    'beforeQty', rawStock, 'changeQty', '1', 'afterQty', tostring(afterQty))
-- 保存受理人 24 小时。订单创建后以 MySQL 为准，无需消费者回写状态。
redis.call('SET', acceptedKey, userId, 'EX', 86400)
return 0
