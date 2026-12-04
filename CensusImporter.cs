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
    internal static readonly string[] SourceTables =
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

    private static string DigitsAsId(string expression) =>
        $"CASE WHEN {expression} ~ '^[0-9]+$' AND pg_input_is_valid({expression}, 'bigint') THEN ({expression})::bigint END";

    // 优先使用完整数字主键，再查原始编码，最后兼容旧库带前缀的主键写法。
    private static string GeoJoin(string column, string? self = null)
    {
        var reference = $"btrim(({column})::text)";
        var numeric = DigitsAsId(reference);
        var stripped = DigitsAsId($"regexp_replace({reference}, '[^0-9]', '', 'g')");
        var join = self is null ? "true" : $"geo.legacy_id <> {self}";
        return $"""
            LEFT JOIN LATERAL (
                SELECT t.id, sg.id AS legacy_id
                FROM legacy_mirror.yf_geographyinfo_tbl sg JOIN census_geographies t ON t.legacy_id = sg.id
                WHERE (sg.id = {numeric} OR NULLIF(btrim(sg.geographyid::text), '') = {reference} OR sg.id = {stripped})
                ORDER BY (sg.id = {numeric}) DESC NULLS LAST,
                         (btrim(sg.geographyid::text) = {reference}) DESC NULLS LAST, sg.id
                LIMIT 1
            ) geo ON {join}
            """;
    }

    private static string UnitJoin(string alias, string column) => $"""
        LEFT JOIN LATERAL (
            SELECT CASE WHEN count(DISTINCT NULLIF(parameter_value::text, '')) = 1
                        THEN min(NULLIF(parameter_value::text, '')) END AS parameter_value,
                   count(DISTINCT NULLIF(parameter_value::text, '')) AS candidate_count
            FROM legacy_mirror.ys_parameter_tbl
            WHERE parameter_class = 'JYZT-ZYDW' AND parameter_key::text = NULLIF(btrim({column}::text), '')
        ) {alias} ON true
        """;

    private static readonly (string Column, string Alias)[] Units =
    [
        ("seedyieldtotalunit", "u1"), ("productyieldtotalunit", "u2"),
        ("seedsalenumtotalunit", "u3"), ("productsalenumtotalunit", "u4"),
    ];

    private static string EntityUnitJoins => string.Join("\n", Units.Select(unit => UnitJoin(unit.Alias, $"e.{unit.Column}")));

    private static string EntityDiagnostics()
    {
        string CountUnits(string comparison) => string.Join(" + ", Units.Select(unit =>
            $"(NULLIF(btrim(e.{unit.Column}::text), '') IS NOT NULL AND {unit.Alias}.candidate_count {comparison})::int"));

        return $"""
            SELECT jsonb_build_object('geography_null', count(*) FILTER (WHERE t.geography_id IS NULL),
                'geography_source_null', count(*) FILTER (WHERE NULLIF(btrim(e.geographyid::text), '') IS NULL),
                'geography_unresolved', count(*) FILTER (WHERE t.geography_id IS NULL AND NULLIF(btrim(e.geographyid::text), '') IS NOT NULL),
                'dictionary_missing', COALESCE(sum({CountUnits("= 0")}), 0),
                'dictionary_ambiguous', COALESCE(sum({CountUnits("> 1")}), 0))::text
            FROM legacy_mirror.yf_businessentity_tbl e JOIN census_entities t ON t.legacy_id = e.id
            {EntityUnitJoins}
            """;
    }

    private static string ReferenceCounts(string source, string target, string where,
        params (string Name, string SourceColumn, string TargetColumn)[] references)
    {
        var counts = string.Join(",\n", references.Select(reference =>
        {
            var absent = $"NULLIF(btrim(s.{reference.SourceColumn}::text), '') IS NULL";
            var missing = $"t.{reference.TargetColumn} IS NULL";
            return $"""
                '{reference.Name}_null', count(*) FILTER (WHERE {missing}),
                '{reference.Name}_source_null', count(*) FILTER (WHERE {absent}),
                '{reference.Name}_unresolved', count(*) FILTER (WHERE {missing} AND NOT ({absent}))
                """;
        }));
        return $"""
            SELECT jsonb_build_object({counts})::text
            FROM legacy_mirror.{source} s JOIN {target} t ON t.legacy_id = s.id
            {where}
            """;
    }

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
        await using var tx = await pg.BeginTransactionAsync(ct);
        foreach (var step in BuildTransforms())
        {
            await using var cmd = pg.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = step.Sql;
            cmd.CommandTimeout = 300;
            var rows = await cmd.ExecuteNonQueryAsync(ct);
            logger.LogInformation("{Step}: {Rows} 行", step.Name, rows);
        }
        await tx.CommitAsync(ct);

        logger.LogInformation("导入完成(行数=处理行数,含幂等刷新,重跑安全)。图片文件拉取暂未做,images 暂存老附件 ID 串。");
    }

    internal static SqlPublicationStep[] BuildTransforms() =>
    [
        new("品种类别", "census_plant_categories", """
            INSERT INTO census_plant_categories (parent_id, name, is_leaf, sort_order, state, memo, create_time, legacy_id)
            SELECT NULL::int, c.icname, c.isleaf = '1',
                   CASE WHEN pg_input_is_valid(c.orderbit::text, 'integer') THEN c.orderbit::text::int ELSE 0 END,
                   c.state = '1', c.memo, c.createtime, c.id
            FROM legacy_mirror.yf_item_category_tbl c
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name,
                is_leaf = EXCLUDED.is_leaf, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        new("品种类别父引用", "census_plant_categories", """
            UPDATE census_plant_categories t SET parent_id = p.id
            FROM legacy_mirror.yf_item_category_tbl c
            LEFT JOIN legacy_mirror.yf_item_category_tbl parent ON parent.id = c.ic_parent_id AND parent.id <> c.id
            LEFT JOIN census_plant_categories p ON p.legacy_id = parent.id
            WHERE t.legacy_id = c.id
            """, ReferenceCounts("yf_item_category_tbl", "census_plant_categories", "", ("parent", "ic_parent_id", "parent_id"))),

        new("品种库", "census_plant_items", """
            INSERT INTO census_plant_items (name, image, category_id, year, output_value, yield, unit_value, unit_yield, sort_order, state, memo, create_time, legacy_id)
            SELECT p.piname, p.piimage, c.id,
                   CASE WHEN p.year::text ~ '^[0-9]+$' AND pg_input_is_valid(p.year::text, 'integer') THEN p.year::text::int END,
                   p.outputvalue, p.yield, p.unit_value, p.unit_yield,
                   CASE WHEN pg_input_is_valid(p.orderbit::text, 'integer') THEN p.orderbit::text::int ELSE 0 END,
                   p.state = '1', p.memo, p.createtime, p.id
            FROM legacy_mirror.yf_plant_item_tbl p
            LEFT JOIN legacy_mirror.yf_item_category_tbl source_category ON source_category.id = p.ic_id
            LEFT JOIN census_plant_categories c ON c.legacy_id = source_category.id
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, image = EXCLUDED.image, category_id = EXCLUDED.category_id,
                year = EXCLUDED.year, output_value = EXCLUDED.output_value, yield = EXCLUDED.yield,
                unit_value = EXCLUDED.unit_value, unit_yield = EXCLUDED.unit_yield, sort_order = EXCLUDED.sort_order,
                state = EXCLUDED.state, memo = EXCLUDED.memo
            """, ReferenceCounts("yf_plant_item_tbl", "census_plant_items", "", ("category", "ic_id", "category_id"))),

        new("地理域", "census_geographies", """
            INSERT INTO census_geographies (parent_id, name, area, content, image_id, sort_order, state, memo, create_time, legacy_id)
            SELECT NULL::int, g.geographyname, g.area, g.cotent, g.imageid, g.sortid, g.state = '1', g.memo, g.createtime, g.id
            FROM legacy_mirror.yf_geographyinfo_tbl g
            ON CONFLICT (legacy_id) DO UPDATE SET name = EXCLUDED.name, area = EXCLUDED.area, content = EXCLUDED.content,
                image_id = EXCLUDED.image_id, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        new("地理域父引用", "census_geographies", $"""
            UPDATE census_geographies c SET parent_id = geo.id
            FROM legacy_mirror.yf_geographyinfo_tbl m
            {GeoJoin("m.geographyid", "m.id")}
            WHERE c.legacy_id = m.id
            """, ReferenceCounts("yf_geographyinfo_tbl", "census_geographies", "", ("parent", "geographyid", "parent_id"))),

        new("经营主体", "census_entities", $"""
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
            {EntityUnitJoins}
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
            """, EntityDiagnostics()),

        new("年度统计", "census_annual_stats", $"""
            INSERT INTO census_annual_stats (geography_id, industry, year, output_value, yield, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, a.propertyclass, a.year::int, a.outputvalue, a.yield, a.area,
                   CASE WHEN pg_input_is_valid(a.sortid::text, 'integer') THEN a.sortid::text::int ELSE 0 END,
                   a.state = '1', a.memo, a.createtime, a.id
            FROM legacy_mirror.yf_geography_propertyinfo_tbl a
            {GeoJoin("a.geographyid")}
            WHERE a.year::text ~ '^[0-9][0-9][0-9][0-9]$'
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, industry = EXCLUDED.industry,
                year = EXCLUDED.year, output_value = EXCLUDED.output_value, yield = EXCLUDED.yield, area = EXCLUDED.area,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """, ReferenceCounts("yf_geography_propertyinfo_tbl", "census_annual_stats",
                "WHERE s.year::text ~ '^[0-9]{4}$'", ("geography", "geographyid", "geography_id"))),

        new("产业面积", "census_industrial_areas", $"""
            INSERT INTO census_industrial_areas (geography_id, industry, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, i.propertyclass, i.area, i.sortid, i.state = '1', i.memo, i.createtime, i.id
            FROM legacy_mirror.yf_industrialarea_tbl i
            {GeoJoin("i.geographyid")}
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, industry = EXCLUDED.industry,
                area = EXCLUDED.area, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """, ReferenceCounts("yf_industrialarea_tbl", "census_industrial_areas", "", ("geography", "geographyid", "geography_id"))),

        new("品种普查", "census_variety_surveys", $"""
            INSERT INTO census_variety_surveys (geography_id, plant_item_id, industry, year, output_value, yield, area, sort_order, state, memo, create_time, legacy_id)
            SELECT geo.id, p.id, v.propertyclass, v.year::int, v.outputvalue, v.yield, v.area,
                   CASE WHEN pg_input_is_valid(v.sortid::text, 'integer') THEN v.sortid::text::int ELSE 0 END,
                   v.state = '1', v.memo, v.createtime, v.id
            FROM legacy_mirror.yf_assortmentcensus_tbl v
            {GeoJoin("v.geographyid")}
            LEFT JOIN legacy_mirror.yf_plant_item_tbl source_item
                ON source_item.id = {DigitsAsId("regexp_replace(v.plantitem_id::text, '[^0-9]', '', 'g')")}
            LEFT JOIN census_plant_items p ON p.legacy_id = source_item.id
            WHERE v.year::text ~ '^[0-9][0-9][0-9][0-9]$'
            ON CONFLICT (legacy_id) DO UPDATE SET geography_id = EXCLUDED.geography_id, plant_item_id = EXCLUDED.plant_item_id,
                industry = EXCLUDED.industry, year = EXCLUDED.year, output_value = EXCLUDED.output_value,
                yield = EXCLUDED.yield, area = EXCLUDED.area, sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """, ReferenceCounts("yf_assortmentcensus_tbl", "census_variety_surveys",
                "WHERE s.year::text ~ '^[0-9]{4}$'", ("geography", "geographyid", "geography_id"), ("plant_item", "plantitem_id", "plant_item_id"))),

        new("土地占比", "census_land_proportions", """
            INSERT INTO census_land_proportions (town_name, area, sort_order, state, memo, create_time, legacy_id)
            SELECT l.townname, l.area, l.sortid, l.state = '1', l.memo, l.createtime, l.id
            FROM legacy_mirror.yf_proportionoperatingland_tbl l
            ON CONFLICT (legacy_id) DO UPDATE SET town_name = EXCLUDED.town_name, area = EXCLUDED.area,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),

        new("产值排行", "census_output_rankings", """
            INSERT INTO census_output_rankings (industry, output_value, sort_order, state, memo, create_time, legacy_id)
            SELECT r.propertyclass, r.outputvalue, r.sortid, r.state = '1', r.memo, r.createtime, r.id
            FROM legacy_mirror.yf_industrialoutputranking_tbl r
            ON CONFLICT (legacy_id) DO UPDATE SET industry = EXCLUDED.industry, output_value = EXCLUDED.output_value,
                sort_order = EXCLUDED.sort_order, state = EXCLUDED.state, memo = EXCLUDED.memo
            """),
    ];
}
