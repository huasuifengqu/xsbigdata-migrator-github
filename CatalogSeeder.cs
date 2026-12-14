using Microsoft.Extensions.Logging;
using Npgsql;

namespace XsBigData.Migrator;

/// <summary>
/// 台账种子一次性导入:老库档案/设备表(legacy_mirror 中转) → 新系统台账九表。
/// 依据《设备台账字段反推.md》翻译规则;按影子列 legacy_id 幂等 upsert,可无限次重跑。
/// 范围:白名单 7 家单位(2026-09-01 本地核定:台创园 + 水稻园/中水东泽/仙鹤花卉/古来承山堂/东郁园林/智慧恬园,
/// 老库 yo_companyinfo_tbl 存在大量测试单位,权威全名待上线对账 getCompanyListPage 后改名);
/// UsingState '1'启用→State=true / '2'禁用→false / '9'假删→不导;类别重名行加老 ID 后缀消歧;
/// 传感器和控制器重码时按老 ID 区分设备(新表 Code 全域唯一);DVR 明文密码不迁,管理页重录。
/// 导入顺序 = 外键依赖序:基地→地块→类别(修父引用)→型号→通讯→DVR→传感器→控制器→摄像机。
/// </summary>
public sealed class CatalogSeeder(ILogger<CatalogSeeder> logger)
{
    /// <summary>白名单 7 家老单位 ID(数据验证:名下地块 48 个恰合"原老系统 48 个基础地块",设备全部挂接于此)。</summary>
    public static readonly long[] BaseWhitelist = [11, 18, 24, 25, 26, 27, 28];

    internal static readonly string[] SourceTables =
    [
        "yo_companyinfo_tbl", "yo_parcel_baseinfo_tbl", "yw_d_deviceclass_tbl", "yw_d_devicemodel_tbl",
        "yw_d_commnication_tbl", "yw_d_videorecord_tbl", "yw_d_sensor_tbl", "yw_d_controller_tbl", "yw_d_camera_tbl",
    ];

    public async Task SeedAsync(NpgsqlConnection pg, CancellationToken ct)
    {
        await using var tx = await pg.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        logger.LogInformation("== 台账种子:镜像中转 → 台账九表(幂等 upsert by legacy_id) ==");
        foreach (var step in BuildTransforms())
        {
            await using var cmd = pg.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = step.Sql;
            cmd.CommandTimeout = 300;
            if (step.Sql.Contains("@whitelisted", StringComparison.Ordinal))
            {
                cmd.Parameters.AddWithValue("whitelisted", BaseWhitelist);
            }

            var rows = await cmd.ExecuteNonQueryAsync(ct);
            logger.LogInformation("{Step}: {Rows} 行", step.Name, rows);
        }

        await tx.CommitAsync(ct);
        logger.LogInformation("种子完成(行数=处理行数,含幂等刷新,重跑安全)。DVR 密码未迁移,管理页重录。");
    }

    // 仅随指定源库的完整快照刷新在线状态，不定时重发台账，不修改启停、开关、控制地址或设备归属。
    internal static async Task<int> RefreshOnlineStateAsync(NpgsqlConnection pg, NpgsqlTransaction tx,
        string table, CancellationToken ct)
    {
        var target = table switch
        {
            "yw_d_controller_tbl" => "control_devices",
            "yw_d_sensor_tbl" => "sensors",
            _ => null,
        };
        if (target is null) return 0;

        await using var cmd = new NpgsqlCommand($"""
            UPDATE public.{target} d
            SET online_state = s.status
            FROM (SELECT id, CASE WHEN usingstate = '1' AND isonline IN (1,2) THEN isonline ELSE 3 END AS status
                  FROM legacy_mirror.{table}) s
            WHERE d.legacy_id = s.id AND d.state AND d.online_state IS DISTINCT FROM s.status
            """, pg, tx);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    // 镜像内坐标为文本。经纬度成对校验，空值、零占位、越界值不参与打点。
    private static string Location(string alias) => $$"""
        CROSS JOIN LATERAL (SELECT
            CASE WHEN btrim({{alias}}.longitude::text) ~ '^[0-9]{1,3}([.][0-9]{1,24})?$' THEN {{alias}}.longitude::float8 END AS lng,
            CASE WHEN btrim({{alias}}.latitude::text) ~ '^[0-9]{1,3}([.][0-9]{1,24})?$' THEN {{alias}}.latitude::float8 END AS lat
        ) coords
        LEFT JOIN LATERAL (SELECT coords.lng, coords.lat
            WHERE coords.lng > 0 AND coords.lng <= 180 AND coords.lat > 0 AND coords.lat <= 90
        ) valid ON true
        """;

    internal static SqlPublicationStep[] BuildTransforms() =>
    [
        // 基地:白名单 7 家,启用/禁用都导(禁用单位在管理页可见可再启),假删/测试单位不导
        new("基地", "bases", """
            INSERT INTO bases (name, address, contact, phone, brief_intro, state, sort_order, memo, create_time, legacy_id, industry)
            SELECT c.name, c.address, c.contact, c.phone, c.briefintro, c.state = '1', COALESCE(CASE WHEN (c.orderbit)::text ~ '^-?[0-9]+$' THEN (c.orderbit)::text::int END, 0), c.memo,
                   COALESCE(c.createtime, now()), c.id,
                   CASE c.name
                       WHEN '水稻园' THEN '粮油'
                       WHEN '智慧恬园' THEN '蔬菜'
                       WHEN '古来承山堂' THEN '茶果,中药'
                       WHEN '仙鹤花卉' THEN '花卉'
                       WHEN '中水东泽' THEN '水产'
                       WHEN '东郁园林' THEN '种业' END
            FROM legacy_mirror.yo_companyinfo_tbl c
            WHERE c.id = ANY(@whitelisted) AND c.state <> '9'
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, address = EXCLUDED.address, contact = EXCLUDED.contact,
                phone = EXCLUDED.phone, brief_intro = EXCLUDED.brief_intro, state = EXCLUDED.state,
                sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo,
                industry = COALESCE(bases.industry, EXCLUDED.industry)
            """),

        // 地块:仅白名单单位名下;usage/centerlot/centerlat 平移,经纬度脏值守卫转 double
        new("地块", "plots", """
            INSERT INTO plots (base_id, name, usage, acreage, center_lng, center_lat, is_monitor, state, sort_order, memo, create_time, legacy_id)
            SELECT b.id, p.bpname, p.usage, p.bpacreage,
                   CASE WHEN p.centerlot ~ '^-?\d+(\.\d+)?$' THEN p.centerlot::double precision END,
                   CASE WHEN p.centerlat ~ '^-?\d+(\.\d+)?$' THEN p.centerlat::double precision END,
                   p.ismonitor = '1', p.state = '1', COALESCE(CASE WHEN (p.orderbit)::text ~ '^-?[0-9]+$' THEN (p.orderbit)::text::int END, 0), p.memo, COALESCE(p.createtime, now()), p.id
            FROM legacy_mirror.yo_parcel_baseinfo_tbl p
            JOIN bases b ON b.legacy_id = p.company_id
            WHERE p.state <> '9' AND p.company_id = ANY(@whitelisted)
            ON CONFLICT (legacy_id) DO UPDATE SET base_id = EXCLUDED.base_id, name = EXCLUDED.name, usage = EXCLUDED.usage,
                acreage = EXCLUDED.acreage, center_lng = EXCLUDED.center_lng, center_lat = EXCLUDED.center_lat,
                is_monitor = EXCLUDED.is_monitor, state = EXCLUDED.state, sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo
            """),

        // 设备类别:全量迁移(BI 分组统计依赖);重名行 rn>1 加老 ID 后缀消歧(device_classes.name 唯一);
        // 父引用先置空,下一步统一修复(两段式,同普查域"地理域父引用"模式)
        new("设备类别", "device_classes", """
            WITH disambiguated AS (
                SELECT c.id, c.classname, c.dataunit, c.orderbit,
                       CASE WHEN row_number() OVER (PARTITION BY classname ORDER BY id) > 1
                            THEN classname || '(' || id || ')' ELSE classname END AS final_name
                FROM legacy_mirror.yw_d_deviceclass_tbl c)
            INSERT INTO device_classes (name, data_unit, state, sort_order, create_time, legacy_id)
            SELECT d.final_name, NULLIF(d.dataunit, '') , true, COALESCE(CASE WHEN (d.orderbit)::text ~ '^-?[0-9]+$' THEN (d.orderbit)::text::int END, 0), now(), d.id
            FROM disambiguated d
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, data_unit = EXCLUDED.data_unit,
                sort_order = EXCLUDED.sort_order
            """),

        new("设备类别父引用", "device_classes", """
            UPDATE device_classes c SET parent_id = p.id
            FROM legacy_mirror.yw_d_deviceclass_tbl m
            JOIN device_classes p ON p.legacy_id = m.class_parent_id
            WHERE c.legacy_id = m.id AND p.id <> c.id
            """),

        // 设备型号:全量迁移(含假删——老系统存在"型号假删但设备仍在用"的挂接,过滤会连坐丢设备,管理页可再清理)
        new("设备型号", "device_models", """
            INSERT INTO device_models (name, category, class_id, signal_type, formula, range_max, range_min, param_value,
                data_unit, supplier, state, sort_order, memo, create_time, legacy_id)
            SELECT m.name, CASE WHEN (m.category)::text ~ '^-?[0-9]+$' THEN (m.category)::text::int END, dc.id, m.signaltype, m.formula, m.rangemax, m.rangemin, m.paramvalue,
                   m.dataunit, m.supplier, m.state = '1', COALESCE(CASE WHEN (m.orderbit)::text ~ '^-?[0-9]+$' THEN (m.orderbit)::text::int END, 0), m.memo, COALESCE(m.createtime, now()), m.id
            FROM legacy_mirror.yw_d_devicemodel_tbl m
            LEFT JOIN device_classes dc ON dc.legacy_id = m.deviceclass_id
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, category = EXCLUDED.category,
                class_id = EXCLUDED.class_id, signal_type = EXCLUDED.signal_type, formula = EXCLUDED.formula,
                range_max = EXCLUDED.range_max, range_min = EXCLUDED.range_min, param_value = EXCLUDED.param_value,
                data_unit = EXCLUDED.data_unit, supplier = EXCLUDED.supplier, state = EXCLUDED.state,
                sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo
            """),

        // 通讯设备:挂基地(不可空,解析失败行不导);comm_state 运行态平移
        new("通讯设备", "comm_devices", $"""
            INSERT INTO comm_devices (code, name, model_id, serial_number, code_address, interval, base_id, comm_state,
                state, sort_order, memo, create_time, legacy_id, longitude, latitude)
            SELECT g.code, g.name, dm.id, g.serialnumber, g.codeaddress, CASE WHEN (g.interval)::text ~ '^-?[0-9]+$' THEN (g.interval)::text::int END, b.id, CASE WHEN (g.commstate)::text ~ '^-?[0-9]+$' THEN (g.commstate)::text::int END,
                   g.usingstate = '1', COALESCE(CASE WHEN (g.orderbit)::text ~ '^-?[0-9]+$' THEN (g.orderbit)::text::int END, 0), g.memo, COALESCE(g.createtime, now()), g.id, valid.lng, valid.lat
            FROM legacy_mirror.yw_d_commnication_tbl g
            JOIN device_models dm ON dm.legacy_id = g.model_id
            JOIN bases b ON b.legacy_id = g.company_id
            {Location("g")}
            WHERE g.usingstate <> '9' AND g.code IS NOT NULL AND g.code <> '' AND g.company_id = ANY(@whitelisted)
            ON CONFLICT (legacy_id) DO UPDATE SET code = EXCLUDED.code, name = EXCLUDED.name, model_id = EXCLUDED.model_id,
                serial_number = EXCLUDED.serial_number, code_address = EXCLUDED.code_address, interval = EXCLUDED.interval,
                base_id = EXCLUDED.base_id, comm_state = EXCLUDED.comm_state, state = EXCLUDED.state,
                sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo,
                longitude = CASE WHEN comm_devices.longitude IS NULL AND comm_devices.latitude IS NULL THEN EXCLUDED.longitude ELSE comm_devices.longitude END,
                latitude = CASE WHEN comm_devices.longitude IS NULL AND comm_devices.latitude IS NULL THEN EXCLUDED.latitude ELSE comm_devices.latitude END
            """),

        // 硬盘录像机:挂基地;明文密码不迁(password_enc 留空,管理页重录)
        new("硬盘录像机", "dvrs", """
            INSERT INTO dvrs (name, model_id, domain_ip, signal_type, username, channel_count, http_port, https_port,
                rtsp_port, server_port, plat_type, init_channel_no, base_id, state, sort_order, memo, create_time, legacy_id)
            SELECT v.name, dm.id, v.domainip, v.signaltype, v.username, CASE WHEN (v.passnumber)::text ~ '^-?[0-9]+$' THEN (v.passnumber)::text::int END, CASE WHEN (v.httpport)::text ~ '^-?[0-9]+$' THEN (v.httpport)::text::int END, CASE WHEN (v.httpsport)::text ~ '^-?[0-9]+$' THEN (v.httpsport)::text::int END,
                   CASE WHEN (v.rtspport)::text ~ '^-?[0-9]+$' THEN (v.rtspport)::text::int END, CASE WHEN (v.serverport)::text ~ '^-?[0-9]+$' THEN (v.serverport)::text::int END, v.plattype, CASE WHEN (v.initpassnumber)::text ~ '^-?[0-9]+$' THEN (v.initpassnumber)::text::int END, b.id, v.state = '1',
                   COALESCE(CASE WHEN (v.orderbit)::text ~ '^-?[0-9]+$' THEN (v.orderbit)::text::int END, 0), v.memo, COALESCE(v.createtime, now()), v.id
            FROM legacy_mirror.yw_d_videorecord_tbl v
            JOIN device_models dm ON dm.legacy_id = v.model_id
            JOIN bases b ON b.legacy_id = v.company_id
            WHERE v.state <> '9' AND v.company_id = ANY(@whitelisted)
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, model_id = EXCLUDED.model_id,
                domain_ip = EXCLUDED.domain_ip, signal_type = EXCLUDED.signal_type, username = EXCLUDED.username,
                channel_count = EXCLUDED.channel_count, http_port = EXCLUDED.http_port, https_port = EXCLUDED.https_port,
                rtsp_port = EXCLUDED.rtsp_port, server_port = EXCLUDED.server_port, plat_type = EXCLUDED.plat_type,
                init_channel_no = EXCLUDED.init_channel_no, base_id = EXCLUDED.base_id, state = EXCLUDED.state,
                sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo
            """),

        // 同一编号可能对应不同测项。已发布的原码优先保留，其余使用老 ID 后缀。
        new("传感器", "sensors", """
            WITH ranked AS (
                SELECT s.*, old.code AS previous_code,
                       row_number() OVER (PARTITION BY lower(btrim(s.code))
                           ORDER BY (old.code = s.code) DESC NULLS LAST, s.id) AS rn
                FROM legacy_mirror.yw_d_sensor_tbl s
                LEFT JOIN sensors old ON old.legacy_id = s.id
                WHERE s.usingstate <> '9' AND btrim(s.code) <> '')
            INSERT INTO sensors (code, name, model_id, comm_device_id, port_num, correct_value, plot_id, up_limit, down_limit,
                online_state, state, sort_order, memo, create_time, legacy_id)
            SELECT CASE WHEN d.rn > 1 OR d.previous_code = d.code || '-L' || d.id
                        THEN d.code || '-L' || d.id ELSE d.code END,
                   d.name, dm.id, cd.id, d.portnum::int, d.correctvalue, pl.id, d.uplimit, d.downlimit,
                   COALESCE(d.isonline, 3)::int, d.usingstate = '1', COALESCE(CASE WHEN (d.orderbit)::text ~ '^-?[0-9]+$' THEN (d.orderbit)::text::int END, 0), d.memo,
                   COALESCE(d.createtime, now()), d.id
            FROM ranked d
            JOIN device_models dm ON dm.legacy_id = d.model_id
            LEFT JOIN comm_devices cd ON cd.legacy_id = d.commucation_id
            LEFT JOIN plots pl ON pl.legacy_id = d.block_id
            ON CONFLICT (legacy_id) DO UPDATE SET code = EXCLUDED.code, name = EXCLUDED.name, model_id = EXCLUDED.model_id,
                comm_device_id = EXCLUDED.comm_device_id, port_num = EXCLUDED.port_num, correct_value = EXCLUDED.correct_value,
                plot_id = EXCLUDED.plot_id, up_limit = EXCLUDED.up_limit, down_limit = EXCLUDED.down_limit,
                online_state = EXCLUDED.online_state, state = EXCLUDED.state, sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo
            """),

        // 编号可跨企业复用。保留已发布设备的编号和 ID，重码仅改变显示编号，指令仍按 legacy_id 映射。
        new("控制器", "control_devices", $"""
            WITH ranked AS (
                SELECT c.*, owner.id AS source_base_id, old.code AS previous_code,
                       row_number() OVER (PARTITION BY lower(btrim(c.code))
                           ORDER BY (old.code = c.code) DESC NULLS LAST, c.id) AS rn
                FROM legacy_mirror.yw_d_controller_tbl c
                JOIN bases owner ON owner.legacy_id = c.company_id
                LEFT JOIN control_devices old ON old.legacy_id = c.id
                WHERE c.usingstate IN ('1','2') AND btrim(c.code) <> '' AND c.company_id = ANY(@whitelisted))
            INSERT INTO control_devices (code, name, model_id, comm_device_id, port_num, travel_operation, travel_time,
                trave_code, plot_id, on_off, online_state, state, sort_order, memo, create_time, legacy_id, longitude, latitude, source_base_id)
            SELECT CASE WHEN d.rn > 1 OR d.previous_code = d.code || '-L' || d.id OR EXISTS (
                       SELECT 1 FROM control_devices occupied
                       WHERE lower(btrim(occupied.code)) = lower(btrim(d.code))
                         AND occupied.legacy_id IS DISTINCT FROM d.id)
                        THEN d.code || '-L' || d.id ELSE d.code END,
                   d.name, dm.id, cd.id, d.portnum::int, d.traveloperation, d.traveltime::int, d.travecode, pl.id,
                   d.onoff = '1', COALESCE(d.isonline, 3)::int, d.usingstate = '1', COALESCE(CASE WHEN (d.orderbit)::text ~ '^-?[0-9]+$' THEN (d.orderbit)::text::int END, 0), d.memo,
                   COALESCE(d.createtime, now()), d.id, valid.lng, valid.lat, d.source_base_id
            FROM ranked d
            JOIN device_models dm ON dm.legacy_id = d.model_id
            LEFT JOIN comm_devices cd ON cd.legacy_id = d.commucation_id
            LEFT JOIN plots pl ON pl.legacy_id = d.block_id
            {Location("d")}
            ON CONFLICT (legacy_id) DO UPDATE SET code = EXCLUDED.code, name = EXCLUDED.name, model_id = EXCLUDED.model_id,
                source_base_id = EXCLUDED.source_base_id,
                comm_device_id = EXCLUDED.comm_device_id, port_num = EXCLUDED.port_num, travel_operation = EXCLUDED.travel_operation,
                travel_time = EXCLUDED.travel_time, trave_code = EXCLUDED.trave_code, plot_id = EXCLUDED.plot_id,
                on_off = EXCLUDED.on_off, online_state = EXCLUDED.online_state, state = EXCLUDED.state,
                sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo,
                longitude = CASE WHEN control_devices.longitude IS NULL AND control_devices.latitude IS NULL THEN EXCLUDED.longitude ELSE control_devices.longitude END,
                latitude = CASE WHEN control_devices.longitude IS NULL AND control_devices.latitude IS NULL THEN EXCLUDED.latitude ELSE control_devices.latitude END
            """),

        // 摄像机:挂地块(可空)+DVR(可空);usingstate NULL 行按未启用不导
        new("摄像机", "cameras", $"""
            INSERT INTO cameras (name, model_id, dvr_id, channel_no, video_url, plot_id, device_number, state,
                sort_order, memo, create_time, legacy_id, longitude, latitude)
            SELECT k.name, dm.id, dv.id, k.passnumber::int, k.videourl, pl.id, k.devicenumber, k.usingstate = '1',
                   COALESCE(k.orderbit, 0)::int, k.memo, COALESCE(k.createtime, now()), k.id, valid.lng, valid.lat
            FROM legacy_mirror.yw_d_camera_tbl k
            JOIN device_models dm ON dm.legacy_id = k.model_id
            LEFT JOIN dvrs dv ON dv.legacy_id = k.videorecord_id
            LEFT JOIN plots pl ON pl.legacy_id = k.block_id
            {Location("k")}
            WHERE k.usingstate IN ('1', '2')
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, model_id = EXCLUDED.model_id, dvr_id = EXCLUDED.dvr_id,
                channel_no = EXCLUDED.channel_no, video_url = EXCLUDED.video_url, plot_id = EXCLUDED.plot_id,
                device_number = EXCLUDED.device_number, state = EXCLUDED.state, sort_order = EXCLUDED.sort_order, memo = EXCLUDED.memo,
                longitude = CASE WHEN cameras.longitude IS NULL AND cameras.latitude IS NULL THEN EXCLUDED.longitude ELSE cameras.longitude END,
                latitude = CASE WHEN cameras.longitude IS NULL AND cameras.latitude IS NULL THEN EXCLUDED.latitude ELSE cameras.latitude END
            """),
    ];
}
