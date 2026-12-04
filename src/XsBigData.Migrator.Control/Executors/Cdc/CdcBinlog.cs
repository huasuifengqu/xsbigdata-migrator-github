using System.Runtime.CompilerServices;
using System.Text;
using MySqlCdc;
using MySqlCdc.Constants;
using MySqlCdc.Events;
using MySqlConnector;

namespace XsBigData.Migrator.Control.Executors.Cdc;

internal sealed record CdcChange(CdcTable Table, object?[]? Before, object?[]? After);
internal sealed record CdcTransaction(LogPosition Position, string? Id, DateTimeOffset? CommittedAt, IReadOnlyList<CdcChange> Changes, long? CommitStart = null);

internal static class CdcBinlog
{
    private static readonly UTF8Encoding Utf8 = new(false, true);

    public static async IAsyncEnumerable<CdcTransaction> ReadAsync(MySqlConnectionStringBuilder source, CdcHead end,
        LogPosition start, IReadOnlyDictionary<string, CdcTable> tables, int rowLimit,
        [EnumeratorCancellation] CancellationToken ct)
    {
        if (start == end.Position)
        {
            yield break;
        }

        var client = new BinlogClient(options =>
        {
            options.Hostname = source.Server;
            options.Port = checked((int)source.Port);
            options.Username = source.UserID;
            options.Password = source.Password;
            options.SslMode = SslMode.Disabled;
            options.Blocking = false;
            options.HeartbeatInterval = TimeSpan.FromSeconds(15);
            options.Binlog = BinlogOptions.FromPosition(start.File, start.Offset);
        });

        var maps = new Dictionary<long, CdcTable?>();
        var cursor = start;
        var changes = new List<CdcChange>();
        long bufferedBytes = 0;
        var inTransaction = false;
        var reachedEnd = false;
        CdcTransaction? finalBoundary = null;
        await foreach (var (header, item) in client.Replicate(ct))
        {
            // Continue the nonblocking stream to EOF after the requested boundary.
            if (reachedEnd)
            {
                continue;
            }

            if (item is RotateEvent rotate)
            {
                var next = new LogPosition(rotate.BinlogFilename, rotate.BinlogPosition);
                if (next == cursor && header.Timestamp == 0)
                {
                    continue;
                }

                if (inTransaction || next.Offset != 4 || end.IndexOf(next.File) != end.IndexOf(cursor.File) + 1)
                {
                    throw new CdcPauseException("日志轮转中断了已验证的连续顺序");
                }

                VerifyEventStart(header, cursor);
                cursor = next;
                maps.Clear();
                if (cursor == end.Position)
                {
                    finalBoundary = new CdcTransaction(cursor, null, null, []);
                    reachedEnd = true;
                }

                continue;
            }

            if (item is HeartbeatEvent || (item is FormatDescriptionEvent && header.NextEventPosition == 0))
            {
                continue;
            }

            VerifyEventStart(header, cursor);
            cursor = cursor with { Offset = header.NextEventPosition };
            if (cursor.File == end.Position.File && cursor.Offset > end.Position.Offset)
            {
                throw new CdcPauseException("日志事件跨越了已固定的读取上界");
            }

            switch (item)
            {
                case QueryEvent query when query.SqlStatement.Equals("BEGIN", StringComparison.OrdinalIgnoreCase):
                    if (inTransaction)
                    {
                        throw new CdcPauseException("出现嵌套或缺少结束事件的源事务");
                    }

                    inTransaction = true;
                    break;
                case TableMapEvent map when inTransaction:
                    var matches = tables.TryGetValue(map.TableName, out var table) && table.Source.Database == map.DatabaseName;
                    if (matches && map.ColumnTypes.Length != table!.Columns.Count)
                    {
                        throw new CdcPauseException($"行事件表结构不匹配：{map.DatabaseName}.{map.TableName}");
                    }

                    maps[map.TableId] = matches ? table : null;
                    break;
                case WriteRowsEvent rows when inTransaction:
                    if (GetTable(maps, rows.TableId) is { } inserts)
                    {
                        RequireFull(rows.ColumnsPresent, inserts);
                        foreach (var row in rows.Rows)
                        {
                            Add(new CdcChange(inserts, null, Normalize(row, inserts)));
                        }
                    }

                    break;
                case DeleteRowsEvent rows when inTransaction:
                    if (GetTable(maps, rows.TableId) is { } deletes)
                    {
                        RequireFull(rows.ColumnsPresent, deletes);
                        foreach (var row in rows.Rows)
                        {
                            Add(new CdcChange(deletes, Normalize(row, deletes), null));
                        }
                    }

                    break;
                case UpdateRowsEvent rows when inTransaction:
                    if (GetTable(maps, rows.TableId) is { } updates)
                    {
                        RequireFull(rows.ColumnsPresentBeforeUpdate, updates);
                        RequireFull(rows.ColumnsPresentAfterUpdate, updates);
                        foreach (var row in rows.Rows)
                        {
                            Add(new CdcChange(updates, Normalize(row.BeforeUpdate, updates), Normalize(row.AfterUpdate, updates)));
                        }
                    }

                    break;
                case XidEvent xid when inTransaction:
                    var committed = new CdcTransaction(cursor, $"xid:{xid.Xid}", DateTimeOffset.FromUnixTimeSeconds(header.Timestamp),
                        changes, header.NextEventPosition - header.EventLength);
                    if (changes.Count > 0)
                    {
                        yield return committed;
                    }
                    else if (cursor == end.Position)
                    {
                        finalBoundary = committed;
                    }

                    changes = [];
                    maps.Clear();
                    bufferedBytes = 0;
                    inTransaction = false;
                    break;
                case QueryEvent query when inTransaction && query.SqlStatement.Equals("ROLLBACK", StringComparison.OrdinalIgnoreCase):
                    changes = [];
                    maps.Clear();
                    bufferedBytes = 0;
                    inTransaction = false;
                    break;
                case FormatDescriptionEvent or GtidEvent or RowsQueryEvent:
                    break;
                case IBinlogEvent when header.EventType is EventType.MySqlPreviousGtidsEvent or EventType.StopEvent or (EventType)34:
                    // 34 is MySQL 5.7 ANONYMOUS_GTID_LOG_EVENT.
                    break;
                case QueryEvent:
                    // Any statement may reference mapped tables through cross-database DDL or routines.
                    throw new CdcPauseException($"日志包含 DDL 或语句模式事件：{cursor.File}:{cursor.Offset}");
                default:
                    throw new CdcPauseException($"不支持的日志事件 {header.EventType}：{cursor.File}:{cursor.Offset}");
            }

            if (cursor == end.Position)
            {
                if (inTransaction)
                {
                    throw new CdcPauseException("日志上界位于尚未完成的源事务内");
                }

                if (item is not XidEvent)
                {
                    finalBoundary = new CdcTransaction(cursor, null, null, []);
                }

                reachedEnd = true;
            }
        }

        ct.ThrowIfCancellationRequested();
        if (!reachedEnd)
        {
            throw new CdcPauseException($"日志提前结束，未到达已记录上界 {end.Position.File}:{end.Position.Offset}");
        }

        if (finalBoundary is not null)
        {
            yield return finalBoundary;
        }

        void Add(CdcChange change)
        {
            changes.Add(change);
            bufferedBytes += Bytes(change.Before) + Bytes(change.After);
            if (changes.Count > rowLimit || bufferedBytes > 64L * 1024 * 1024)
            {
                throw new CdcPauseException("源事务超过 CDC 的原子处理上限，请通过新快照建立基线");
            }
        }
    }

    private static void VerifyEventStart(EventHeader header, LogPosition start)
    {
        // A real ROTATE is the final event of the old file and MySQL may omit its end_log_pos.
        if (header.EventType == EventType.RotateEvent && header.NextEventPosition == 0 && header.Timestamp != 0)
        {
            return;
        }

        if (header.EventLength < 19 || header.NextEventPosition - header.EventLength != start.Offset)
        {
            throw new CdcPauseException($"日志事件边界不连续：{start.File}:{start.Offset}");
        }
    }

    private static CdcTable? GetTable(Dictionary<long, CdcTable?> maps, long id) =>
        maps.TryGetValue(id, out var table) ? table : throw new CdcPauseException("行事件缺少同一源事务的表映射");

    private static void RequireFull(bool[] bitmap, CdcTable table)
    {
        if (bitmap.Length != table.Columns.Count || bitmap.Any(value => !value))
        {
            throw new CdcPauseException($"行事件缺少完整镜像：{table.Source.Table}");
        }
    }

    private static object?[] Normalize(RowData row, CdcTable table)
    {
        if (row.Cells.Count != table.Columns.Count)
        {
            throw new CdcPauseException($"列数与源签名不一致：{table.Source.Table}");
        }

        try
        {
            return row.Cells.Select((cell, index) => cell is null ? null
                : NormalizeCell(cell, table.Columns[index], table.Source.Columns[index].PgType)).ToArray();
        }
        catch (Exception ex) when (ex is OverflowException or InvalidCastException or ArgumentException)
        {
            throw new CdcPauseException($"行事件无法无损转换：{table.Source.Table}，{ex.GetType().Name}");
        }
    }

    private static object NormalizeCell(object cell, CdcColumn column, string targetType)
    {
        object converted = column.DataType switch
        {
            "tinyint" when !column.Unsigned => unchecked((sbyte)(byte)cell),
            "smallint" when column.Unsigned => unchecked((ushort)(short)cell),
            "mediumint" when column.Unsigned => unchecked((uint)(int)cell) & 0x00FF_FFFF,
            "mediumint" => ((int)cell << 8) >> 8,
            "int" when column.Unsigned => unchecked((uint)(int)cell),
            "bigint" when column.Unsigned => unchecked((ulong)(long)cell),
            _ => cell,
        };

        return targetType switch
        {
            "boolean" => Convert.ToBoolean(converted),
            "smallint" => Convert.ToInt16(converted),
            "integer" => Convert.ToInt32(converted),
            "bigint" => Convert.ToInt64(converted),
            _ => DecodeText(converted),
        };
    }

    private static string DecodeText(object value)
    {
        var text = value switch
        {
            string s => s,
            byte[] bytes => Utf8.GetString(bytes),
            _ => throw new InvalidCastException(),
        };
        if (text.Contains('\0'))
        {
            throw new ArgumentException("目标文本无法存储 NUL");
        }

        return text;
    }

    private static long Bytes(object?[]? row) => row?.Sum(value => value is string text ? text.Length * 2L : 32L) ?? 0;
}
