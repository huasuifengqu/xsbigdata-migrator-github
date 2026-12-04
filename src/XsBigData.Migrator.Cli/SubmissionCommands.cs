using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Cli;

internal sealed class SubmissionCommands(
    RequestService requests, JobConfigurationService jobs, ActorContext actor, CliArguments input)
{
    public static bool IsBuiltIn(string target) => Kind(target) != "mirror";

    public static JobDefinition Definition(string target, string mode = "auto", int? interval = null)
    {
        string kind = Kind(target);
        if (kind != "mirror")
        {
            string key = kind == "sensor-pipeline" ? "$sensorReadings" : $"${kind}";
            return new(key, kind, interval is not null, interval ?? 60, "incremental", null, null);
        }

        var table = target.StartsWith("mirror/", StringComparison.OrdinalIgnoreCase) ? target["mirror/".Length..] : target;
        if (table.Length == 0 || table.StartsWith('$'))
        {
            throw new ControlException(ControlErrors.Invalid, $"未知作业:{target}");
        }

        return new(MirrorSync.StateKey(table), "mirror", interval is not null, interval ?? 60, mode, table, null);
    }

    public async Task<int> SubmitAsync()
    {
        var mode = input.Flags.GetValueOrDefault("--mode");
        if (mode is not null && mode is not ("auto" or "full" or "incremental" or "reconcile"))
        {
            mode = "auto";
        }

        var range = ReadRange(mode);
        var limit = ReadNumber("--limit");
        var wait = ReadNumber("--wait") ?? 300;
        if (wait > int.MaxValue)
        {
            throw new ControlException(ControlErrors.Invalid, "--wait 超过支持范围");
        }

        var targets = input.Command == "cdc" ? [await ConfigureCdcAsync()] : await ResolveJobTargetsAsync();
        if (targets.Length == 0)
        {
            Console.WriteLine("作业库为空:先 select add,或 run <表名> 直接指定");
            return 0;
        }

        var structured = input.Command == "cdc" || input.Flags.ContainsKey("--json")
            || (input.Command == "run" && !input.Flags.ContainsKey("--cli") && input.Targets.Count == 1
                && (input.Targets[0].StartsWith("mirror/", StringComparison.Ordinal) || input.Targets[0] == "$sensorReadings"));
        var accepted = await requests.SubmitCliAsync(actor, targets, input.Flags.GetValueOrDefault("--key"), mode, limit, range);
        if (structured)
        {
            WriteJson(accepted);
        }
        else
        {
            Console.Error.WriteLine($"请求编号 {accepted.RequestId:D}");
        }

        if (input.Flags.ContainsKey("--no-wait"))
        {
            return 0;
        }

        if (!structured && input.Command == "history")
        {
            Console.WriteLine($"历史导入开始{(limit.HasValue ? $"(--limit {limit})" : "(全量)")}…");
        }

        using var stop = new CancellationTokenSource();
        ConsoleCancelEventHandler cancel = (_, e) =>
        {
            e.Cancel = true;
            stop.Cancel();
        };
        Console.CancelKeyPress += cancel;
        try
        {
            var clock = Stopwatch.StartNew();
            while (clock.Elapsed.TotalSeconds < wait)
            {
                var result = await FindAsync(accepted.RequestId, stop.Token);
                var exit = ExitCode(result.Status);
                if (exit != 3)
                {
                    if (structured)
                    {
                        WriteJson(result.View);
                    }
                    else
                    {
                        WriteLegacyResult(result.View);
                    }

                    return exit;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(500), stop.Token);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            Console.Error.WriteLine($"已停止等待，可用 result {accepted.RequestId:D} 查询");
            return 3;
        }
        finally
        {
            Console.CancelKeyPress -= cancel;
        }

        Console.Error.WriteLine(JsonSerializer.Serialize(new ControlProblem(
            "wait-timeout", $"等待超时，请求仍可通过 result {accepted.RequestId:D} 查询"), ControlContract.Json));
        return 3;
    }

    public async Task<int> ResultAsync(Guid id)
    {
        var (status, view) = await FindAsync(id);
        WriteJson(view);
        return ExitCode(status);
    }

    private async Task<(string Status, object View)> FindAsync(Guid id, CancellationToken ct = default)
    {
        if (await requests.GetGroupAsync(id, ct) is { } group)
        {
            return (group.Status, group);
        }

        if (await requests.GetAsync(id, ct) is { } request)
        {
            return (request.Status, request);
        }

        throw new ControlException(ControlErrors.NotFound, $"请求不存在:{id:D}");
    }

    private async Task<JobDefinition> ConfigureCdcAsync()
    {
        var every = input.Flags.GetValueOrDefault("--every");
        var interval = every is null ? (int?)null : checked((int)Math.Max(1, SyncJobConfig.ParseEvery(every).TotalSeconds));
        var definition = CdcJob.Define(input.Targets, interval);
        var rebuild = input.Flags.ContainsKey("--new-source-epoch");
        if (rebuild || interval.HasValue)
        {
            await jobs.SetSelectionAsync(actor, definition, true, interval, rebuild);
        }

        return definition;
    }

    private async Task<JobDefinition[]> ResolveJobTargetsAsync()
    {
        if (input.Command != "run")
        {
            return [Definition(input.Command)];
        }

        var configured = await jobs.ListAsync();
        return input.Targets.Count == 0 ? configured.Select(ConfigurationJob).ToArray()
            : input.Targets.Select(target =>
            {
                var job = configured.FirstOrDefault(candidate =>
                    candidate.JobKey.Equals(target, StringComparison.OrdinalIgnoreCase)
                    || string.Equals(candidate.SourceTable, target, StringComparison.OrdinalIgnoreCase));
                return job is null ? Definition(target) : ConfigurationJob(job);
            }).ToArray();
    }

    private JsonElement? ReadRange(string? mode)
    {
        var first = input.Flags.GetValueOrDefault("--from-id");
        var last = input.Flags.GetValueOrDefault("--to-id");
        if (mode != "reconcile")
        {
            if (first is not null || last is not null)
            {
                throw new ControlException(ControlErrors.Invalid, "--from-id 和 --to-id 仅用于 --mode reconcile");
            }

            return null;
        }

        if (!long.TryParse(first, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var fromId)
            || !long.TryParse(last, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var toId) || fromId > toId)
        {
            throw new ControlException(ControlErrors.Invalid, "定向补读需要有效的 --from-id 和 --to-id（包含两端）");
        }

        return JsonSerializer.SerializeToElement(new { fromId, toId }, ControlContract.Json);
    }

    private long? ReadNumber(string flag)
    {
        if (!input.Flags.TryGetValue(flag, out var value))
        {
            return null;
        }

        if (long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
        {
            return parsed;
        }

        throw new ControlException(ControlErrors.Invalid, $"{flag} 需要非负整数");
    }

    private static void WriteLegacyResult(object view)
    {
        if (view is RequestView job)
        {
            if (job.LastError is { } error && job.Status != "succeeded")
            {
                Console.Error.WriteLine($"✗ {job.JobKey}: {ExceptionRedactor.Redact(error)}");
            }

            return;
        }

        if (view is RequestGroupView group)
        {
            foreach (var child in group.Children)
            {
                var error = child.LastError is null ? "" : $" {ExceptionRedactor.Redact(child.LastError)}";
                Console.Error.WriteLine($"  {child.JobKey} {child.Status}{error}");
            }
        }
    }

    private static JobDefinition ConfigurationJob(JobConfiguration job) =>
        new(job.JobKey, job.Kind, job.Enabled, job.IntervalSeconds, job.Mode, job.SourceTable, job.Note);

    private static string Kind(string target) => target.ToLowerInvariant() switch
    {
        "$sensorreadings" => "sensor-pipeline",
        "$history" or "history" => "history",
        "$map" or "map" => "map",
        "$seed-catalog" or "seed-catalog" => "seed-catalog",
        "$replay-quarantine" or "replay-quarantine" => "replay-quarantine",
        "$census" or "census" => "census",
        _ => "mirror",
    };

    private static int ExitCode(string status) => status switch
    {
        "succeeded" => 0,
        "failed" or "canceled" => 1,
        _ => 3,
    };

    private static void WriteJson(object value) => Console.WriteLine(JsonSerializer.Serialize(value, ControlContract.Json));
}
