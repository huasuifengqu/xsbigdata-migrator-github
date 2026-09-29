using Microsoft.Extensions.Logging;
using MySqlConnector;
using Npgsql;

namespace XsBigData.Migrator;

/// <summary>
/// 普查数据一次性导入:老库 yf_* 全量镜像到 legacy_mirror 中转 → SQL 转换幂等 upsert 进 census_* 新模型。
/// 依据《BI收编方案.md》§二;按 legacy_id 冲突去重,可无限次重跑;单位字典(JYZT-ZYDW)在 SQL 内联翻译,翻不到保留原 key。
/// 导入顺序 = 外键依赖序:类别→品种→地理域→(修父引用)→经营主体→年度统计→产业面积→品种普查→土地占比→产值排行。
/// </summary>
public sealed class CensusImporter(MirrorSync mirrorSync, ILogger<CensusImporter> logger)
{
    /// <summary>镜像中转的源表(均为小表,全量刷即可)。</summary>
    private static readonly string[] SourceTables =
    [
        "yf_item_category_tbl",
        "yf_plant_item_tbl",
        "yf_geographyinfo_tbl",
        "yf_businessentity_tbl",
        "yf_geography_propertyinfo_tbl",
        "yf_industrialarea_tbl",
        "yf_assortmentcensus_tbl",
        "yf_proportionoperatingland_tbl",
        "yf_industrialoutputranking_tbl",
        "ys_parameter_tbl",
    ];

    /// <summary>
    /// 地理引用清洗:老表 GeographyID 列双重语义——可能是地理域主键,也可能是编码列(yf_geographyinfo_tbl.geographyid)。
    /// 双路匹配:先按数字直接对 legacy_id,再按编码列中转,都不中置空(导入后按 NULL 计数人工核对)。
    /// </summary>
    private static string GeoJoin(string column) =>
        $"""
        LEFT JOIN legacy_mirror.yf_geographyinfo_tbl mgeo ON mgeo.geographyid = {column}
        LEFT JOIN census_geographies geo ON geo.legacy_id = COALESCE(
            NULLIF(regexp_replace({column}, '\D', '', 'g'), '')::bigint, mgeo.id)
        """;


    public async Task ImportAsync(MySqlConnection mySql, NpgsqlConnection pg, CancellationToken ct)
    {
        logger.LogInformation("== 第一步:源表镜像到 legacy_mirror 中转 ==");
        var database = mySql.Database;
        var catalog = await LegacyCatalog.ListTablesAsync(mySql, database, ct);
        foreach (var table in SourceTables)
        {
            var info = catalog.FirstOrDefault(t => t.Name == table)
                ?? throw new InvalidOperationException($"老库缺少普查源表:{table}");
            logger.LogInformation("{Result}", await mirrorSync.ExecuteAsync(mySql, pg, database, info, "full", ct));
        }

        logger.LogInformation("== 第二步:转换 upsert 进 census_* ==");
        foreach (var (name, sql) in BuildTransforms())
        {
            await using var cmd = pg.CreateCommand();
            cmd.CommandText = sql;
            cmd.CommandTimeout = 300;
            var rows = await cmd.ExecuteNonQueryAsync(ct);
            logger.LogInformation("{Step}: {Rows} 行", name, rows);
        }

        logger.LogInformation("导入完成(行数=处理行数,含幂等刷新,重跑安全)。图片文件拉取暂未做,images 暂存老附件 ID 串。");
    }

    private static (string Name, string Sql)[] BuildTransforms() =>
    [
        ("品种类别", $"""
            INSERT INTO census_plant_categories (parent_id, name, is_leaf, sort_order, state, memo, create_time, legacy_id)
            SELECT pc.id, c.icname, c.isleaf = '1', CASE WHEN (c.orderbit)::text ~ '^-?[0-9]+$' THEN (c.orderbit)::text::int END, c.state = '1', c.memo, c.createtime, c.id
            FROM legacy_mirror.yf_item_category_tbl c
            LEFT JOIN census_plant_categories pc ON pc.legacy_id = c.ic_parent_id
            ON CONFLICT (legacy_id) DO UPDATE SET parent_id = EXCLUDED.parent_id, name = EXCLUDED.name,
                is_leaf = EXCLUDED.is_leaf, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("品种库", $"""
            INSERT INTO census_plant_items (name, image, category_id, year, output_value, yield, unit_value, unit_yield, sort_order, state, memo, create_time, legacy_id)
            SELECT p.piname, p.piimage, c.id,
                   CASE WHEN p.year ~ '^\d+$' THEN p.year::int END,
                   p.outputvalue, p.yield, p.unit_value, p.unit_yield,
                   CASE WHEN (p.orderbit)::text ~ '^-?[0-9]+$' THEN (p.orderbit)::text::int END, p.state = '1', p.memo, p.createtime, p.id
            FROM legacy_mirror.yf_plant_item_tbl p
            LEFT JOIN census_plant_categories c ON c.legacy_id = p.ic_id
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, image = EXCLUDED.image, category_id = EXCLUDED.category_id,
                year = EXCLUDED.year, output_value = EXCLUDED.output_value, yield = EXCLUDED.yield,
                unit_value = EXCLUDED.unit_value, unit_yield = EXCLUDED.unit_yield, sort_order = EXCLUDED.sort_order,
                state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("地理域", """
            INSERT INTO census_geographies (parent_id, name, area, content, image_id, sort_order, state, memo, create_time, legacy_id)
            SELECT NULL::int, g.geographyname, g.area, g.cotent, g.imageid, g.sortid, g.state = '1', g.memo, g.createtime, g.id
            FROM legacy_mirror.yf_geographyinfo_tbl g
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, area = EXCLUDED.area, content = EXCLUDED.content,
                image_id = EXCLUDED.image_id, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("地理域父引用", """
            UPDATE census_geographies c SET parent_id = p.id
            FROM legacy_mirror.yf_geographyinfo_tbl m
            JOIN census_geographies p ON p.legacy_id = NULLIF(regexp_replace(m.geographyid, '\D', '', 'g'), '')::bigint
            WHERE c.legacy_id = m.id AND p.id <> c.id
            """),

        ("经营主体", $"""
            INSERT INTO census_entities (name, geography_id, industry, entity_type, varieties, area, legal_person, address, lat, lon,
                brand, authentication, level, farm_code, awarding_bodies, show_time, content, images,
                seed_yield_total, product_yield_total, seed_sale_num_total, product_sale_num_total,
                seed_sale_money_total, product_sale_money_total,
                seed_yield_unit, product_yield_unit, seed_sale_num_unit, product_sale_num_unit,
                sort_order, state, memo, create_time, legacy_id)
            SELECT e.bename, geo.id, e.propertyclass, e.typeclass, e.varieties, e.area, e.legalperson, e.address, e.lat, e.lon,
                e.brand, e.authentication, e.level, e.farmcode, e.awardingbodies, e.showtime, e.cotent, e.imageurl,
                CASE WHEN e.seedyieldtotal ~ '^\d+$' THEN e.seedyieldtotal::bigint END, CASE WHEN e.productyieldtotal ~ '^\d+$' THEN e.productyieldtotal::bigint END, CASE WHEN e.seedsalenumtotal ~ '^\d+$' THEN e.seedsalenumtotal::bigint END, CASE WHEN e.productsalenumtotal ~ '^\d+$' THEN e.productsalenumtotal::bigint END,
                CASE WHEN e.seedsalemontotal ~ '^\d+$' THEN e.seedsalemontotal::bigint END, CASE WHEN e.productsalemontotal ~ '^\d+$' THEN e.productsalemontotal::bigint END,
                COALESCE(u1.parameter_value, e.seedyieldtotalunit), COALESCE(u2.parameter_value, e.productyieldtotalunit),
                COALESCE(u3.parameter_value, e.seedsalenumtotalunit), COALESCE(u4.parameter_value, e.productsalenumtotalunit),
                e.sortid, e.state = '1', e.memo, e.createtime, e.id
            FROM legacy_mirror.yf_businessentity_tbl e
            {GeoJoin("e.geographyid")}
            LEFT JOIN legacy_mirror.ys_parameter_tbl u1 ON u1.parameter_class = 'JYZT-ZYDW' AND u1.parameter_key = e.seedyieldtotalunit
            LEFT JOIN legacy_mirror.ys_parameter_tbl u2 ON u2.parameter_class = 'JYZT-ZYDW' AND u2.parameter_key = e.productyieldtotalunit
            LEFT JOIN legacy_mirror.ys_parameter_tbl u3 ON u3.parameter_class = 'JYZT-ZYDW' AND u3.parameter_key = e.seedsalenumtotalunit
            LEFT JOIN legacy_mirror.ys_parameter_tbl u4 ON u4.parameter_class = 'JYZT-ZYDW' AND u4.parameter_key = e.productsalenumtotalunit
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, geography_id = EXCLUDED.geography_id,
                industry = EXCLUDED.industry, entity_type = EXCLUDED.entity_type, varieties = EXCLUDED.varieties,
                area = EXCLUDED.area, legal_person = EXCLUDED.legal_person, address = EXCLUDED.address,
                lat = EXCLUDED.lat, lon = EXCLUDED.lon, brand = EXCLUDED.brand, authentication = EXCLUDED.authentication,
                level = EXCLUDED.level, farm_code = EXCLUDED.farm_code, awarding_bodies = EXCLUDED.awarding_bodies,
                show_time = EXCLUDED.show_time, content = EXCLUDED.content, images = EXCLUDED.images,
                seed_yield_total = EXCLUDED.seed_yield_total, product_yield_total = EXCLUDED.product_yield_total,
                seed_sale_num_total = EXCLUDED.seed_sale_num_total, product_sale_num_total = EXCLUDED.product_sale_num_total,
                seed_sale_money_total = EXCLUDED.seed_sale_money_total, product_sale_money_total = EXCLUDED.product_sale_money_total,
                seed_yield_unit = EXCLUDED.seed_yield_unit, product_yield_unit = EXCLUDED.product_yield_unit,
                seed_sale_num_unit = EXCLUDED.seed_sale_num_unit, product_sale_num_unit = EXCLUDED.product_sale_num_unit,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("年度统计", $"""
            INSERT INTO census_annual_stats (geography_id, industry, year, output_value, yield, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, a.propertyclass, a.year::int, a.outputvalue, a.yield, a.area, CASE WHEN (a.sortid)::text ~ '^-?[0-9]+$' THEN (a.sortid)::text::int END, a.state = '1', a.memo, a.createtime, a.id
            FROM legacy_mirror.yf_geography_propertyinfo_tbl a
            {GeoJoin("a.geographyid")}
            WHERE a.year ~ '^\d\d\d\d$'
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, industry = EXCLUDED.industry,
                year = EXCLUDED.year, output_value = EXCLUDED.output_value, yield = EXCLUDED.yield, area = EXCLUDED.area,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("产业面积", $"""
            INSERT INTO census_industrial_areas (geography_id, industry, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, i.propertyclass, i.area, i.sortid, i.state = '1', i.memo, i.createtime, i.id
            FROM legacy_mirror.yf_industrialarea_tbl i
            {GeoJoin("i.geographyid")}
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, industry = EXCLUDED.industry,
                area = EXCLUDED.area, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("品种普查", $"""
            INSERT INTO census_variety_surveys (geography_id, plant_item_id, industry, year, output_value, yield, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, p.id, v.propertyclass, v.year::int, v.outputvalue, v.yield, v.area, CASE WHEN (v.sortid)::text ~ '^-?[0-9]+$' THEN (v.sortid)::text::int END, v.state = '1', v.memo, v.createtime, v.id
            FROM legacy_mirror.yf_assortmentcensus_tbl v
            {GeoJoin("v.geographyid")}
            LEFT JOIN census_plant_items p ON p.legacy_id = NULLIF(regexp_replace(v.plantitem_id, '\D', '', 'g'), '')::bigint
            WHERE v.year ~ '^\d\d\d\d$'
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, plant_item_id = EXCLUDED.plant_item_id,
                industry = EXCLUDED.industry, year = EXCLUDED.year, output_value = EXCLUDED.output_value,
                yield = EXCLUDED.yield, area = EXCLUDED.area, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("土地占比", """
            INSERT INTO census_land_proportions (town_name, area, sort_order, state, memo, create_time, legacy_id)
            SELECT l.townname, l.area, l.sortid, l.state = '1', l.memo, l.createtime, l.id
            FROM legacy_mirror.yf_proportionoperatingland_tbl l
            ON CONFLICT (legacy_id) DO UPDATE SET town_name = EXCLUDED.town_name, area = EXCLUDED.area,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        ("产值排行", """
            INSERT INTO census_output_rankings (industry, output_value, sort_order, state, memo, create_time, legacy_id)
            SELECT r.propertyclass, r.outputvalue, r.sortid, r.state = '1', r.memo, r.createtime, r.id
            FROM legacy_mirror.yf_industrialoutputranking_tbl r
            ON CONFLICT (legacy_id) DO UPDATE SET industry = EXCLUDED.industry, output_value = EXCLUDED.output_value,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),
    ];
}
