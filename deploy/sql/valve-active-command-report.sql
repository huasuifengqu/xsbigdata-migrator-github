-- S4-01 阀门活动命令核对(只读;升级前后均可在目标 PG 执行)
-- 1) 每设备活动命令数:升级完成并建唯一索引后,任何 >1 的行都是异常。
SELECT device_id, count(*) AS active_count,
       array_agg(id ORDER BY id) AS command_ids
FROM public.control_logs
WHERE dispatch_state IN ('pending', 'dispatching', 'dispatched', 'unverified')
GROUP BY device_id
HAVING count(*) > 1
ORDER BY device_id;

-- 2) 升级期冲突处置:被作废的旧命令、保留者与依据(逐设备处置记录)。
SELECT id, device_id, act_order, create_time,
       superseded_at, superseded_by, supersede_reason
FROM public.control_logs
WHERE superseded_at IS NOT NULL
ORDER BY device_id, id;

-- 3) 待核对清单:设备保持占用,需授权裁定后才可再下发。
SELECT id, device_id, act_order, dispatch_state, create_time,
       dispatched_at, dispatch_hold_reason
FROM public.control_logs
WHERE dispatch_state = 'unverified'
ORDER BY create_time;

-- 4) 已派发未回执(按派发时间倒序):观察老采集机消费延迟。
SELECT id, device_id, act_order, legacy_log_id, dispatched_at,
       now()::timestamp - dispatched_at AS waiting
FROM public.control_logs
WHERE dispatch_state = 'dispatched'
ORDER BY dispatched_at NULLS LAST;
