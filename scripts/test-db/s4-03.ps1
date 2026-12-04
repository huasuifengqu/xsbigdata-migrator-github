# S4-03 影子核对、单 Relay 接管与灾备演练(本机一次性数据库 + 两个真实 Relay 进程 + 模拟回执端)
# 前置:本机 PostgreSQL 18(postgres/postgres)、MySQL 9.7 夹具(3307,root 空口令,见 start-mysql-dev.ps1)
# 用法:pwsh -NoProfile -File ./scripts/test-db/s4-03.ps1 [-Configuration Release]
[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')][string]$Configuration = 'Release',
    [string]$OutputDirectory
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$psql = 'C:\Program Files\PostgreSQL\18\bin\psql.exe'
$pgDump = 'C:\Program Files\PostgreSQL\18\bin\pg_dump.exe'
$mysql = 'C:\Program Files\MySQL\MySQL Server 9.7\bin\mysql.exe'
if (-not (Test-Path $psql)) { throw "找不到 psql: $psql" }
if (-not (Test-Path $mysql)) { throw "找不到 mysql: $mysql" }

if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $repo "artifacts/s4-03-$([DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss'))-$PID"
}
$output = (New-Item -ItemType Directory -Path $OutputDirectory -Force).FullName
if (Get-ChildItem -LiteralPath $output -Force) { throw "输出目录应为空: $output" }

$suffix = [Guid]::NewGuid().ToString('N').Substring(0, 10)
$pgDb = "xsb_s403_$suffix"
$pgRestoreDb = "xsb_s403r_$suffix"
$myDb = "xsb_s403_$suffix"
$env:PGPASSWORD = 'postgres'
$relays = [Collections.Generic.List[System.Diagnostics.Process]]::new()
$relayLogs = [Collections.Generic.List[string]]::new()
$summary = [ordered]@{
    startedAt = (Get-Date).ToString('s')
    pgDatabase = $pgDb
    mysqlDatabase = $myDb
    scenarios = [Collections.Generic.List[object]]::new()
}

function Invoke-Psql([string]$Database, [string]$Sql) {
    $result = & $psql -h 127.0.0.1 -U postgres -d $Database -v ON_ERROR_STOP=1 -q -Atc $Sql
    if ($LASTEXITCODE -ne 0) { throw "psql 失败: $Sql" }
    return ($result | Out-String).Trim()
}

function Invoke-PsqlFile([string]$Database, [string]$Path) {
    & $psql -h 127.0.0.1 -U postgres -d $Database -v ON_ERROR_STOP=1 -q -f $Path | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "psql -f 失败: $Path" }
}

function Invoke-MySql([string]$Sql) {
    $result = & $mysql --protocol=tcp -h 127.0.0.1 -P 3307 -u root -N -B -e $Sql $myDb
    if ($LASTEXITCODE -ne 0) { throw "mysql 失败: $Sql" }
    return ($result | Out-String).Trim()
}

function Start-Relay([string]$Name, [string]$Mode, [bool]$Migrate, [string]$Database = $pgDb) {
    $dll = Join-Path $repo "src/XsBigData.Migrator.Relay/bin/$Configuration/net10.0/XsBigData.Migrator.Relay.dll"
    $log = Join-Path $output "relay-$Name.log"
    $env:ConnectionStrings__Default = "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres;Database=$Database"
    $env:ConnectionStrings__LegacyMySql = "Server=127.0.0.1;Port=3307;User ID=root;Password=;Database=$myDb;SslMode=None"
    $env:Control__Valve__Enabled = 'true'
    $env:Control__Valve__Mode = $Mode
    $env:Control__Valve__PollSeconds = '1'
    $env:Control__Valve__ReceiptTimeoutSeconds = '20'
    $env:Control__MigrateOnStart = if ($Migrate) { 'true' } else { 'false' }
    $env:Control__WorkerInstanceId = "s403-$Name"
    $process = Start-Process -FilePath 'dotnet' -ArgumentList @($dll) -PassThru -NoNewWindow `
        -RedirectStandardOutput $log -RedirectStandardError "$log.err"
    $relays.Add($process)
    $relayLogs.Add($log)
    return $process
}

function Stop-Relay([System.Diagnostics.Process]$Process) {
    if ($Process -and -not $Process.HasExited) {
        Stop-Process -Id $Process.Id -Force -ErrorAction SilentlyContinue
        $Process.WaitForExit(5000) | Out-Null
    }
}

function Wait-Schema {
    for ($i = 0; $i -lt 120; $i++) {
        $version = & $psql -h 127.0.0.1 -U postgres -d $pgDb -Atc "SELECT COALESCE(max(version),0) FROM control.schema_migration" 2>$null
        if ($LASTEXITCODE -eq 0 -and (($version | Out-String).Trim()) -eq '13') { return }
        Start-Sleep -Milliseconds 500
    }
    throw '控制库未迁移到版本 13'
}

function Wait-Until([scriptblock]$Probe, [int]$Seconds, [string]$Label) {
    for ($i = 0; $i -lt $Seconds * 4; $i++) {
        if (& $Probe) { return }
        Start-Sleep -Milliseconds 250
    }
    throw "等待超时: $Label"
}

Push-Location $repo
try {
    Write-Host '[s4-03] 构建'
    & dotnet build XsBigData.Migrator.slnx -c $Configuration | Tee-Object -FilePath (Join-Path $output 'build.log') | Out-Null
    if ($LASTEXITCODE -ne 0) { throw '构建失败' }

    Write-Host '[s4-03] 建库'
    & $mysql --protocol=tcp --default-character-set=utf8mb4 -h 127.0.0.1 -P 3307 -u root -e "DROP DATABASE IF EXISTS $myDb; CREATE DATABASE $myDb CHARACTER SET utf8mb4" | Out-Null
    Invoke-Psql 'postgres' "CREATE DATABASE $pgDb TEMPLATE template0 ENCODING 'UTF8'" | Out-Null

    $seedPg = Join-Path $output 'seed-pg.sql'
    @"
CREATE TABLE public.control_devices (
    id integer PRIMARY KEY,
    legacy_id bigint,
    name text,
    on_off boolean,
    updated_at timestamp without time zone
);
CREATE TABLE public.control_logs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id integer NOT NULL,
    act_order text NOT NULL DEFAULT 'AC-OPEN',
    act_param text,
    act_type text NOT NULL DEFAULT '1',
    execute_result text,
    creator_id integer,
    create_time timestamp without time zone NOT NULL DEFAULT now(),
    legacy_log_id bigint,
    dispatched_at timestamp without time zone,
    executed_at timestamp without time zone,
    dispatching_at timestamp without time zone,
    dispatch_hold_reason text,
    superseded_at timestamp without time zone,
    superseded_by bigint,
    supersede_reason text,
    reconciled_by integer,
    reconciled_at timestamp without time zone,
    reconcile_basis text
);
INSERT INTO public.control_devices VALUES (1, 500001, '一号阀', false, now()), (2, 500002, '二号阀', false, now());
"@ | Set-Content -LiteralPath $seedPg -Encoding utf8
    Invoke-PsqlFile $pgDb $seedPg

    $seedMy = Join-Path $output 'seed-mysql.sql'
    @"
CREATE TABLE yw_d_controller_tbl (
    ID bigint unsigned NOT NULL AUTO_INCREMENT,
    Name varchar(64),
    PRIMARY KEY (ID)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE yw_c_control_log_tbl (
    ID bigint unsigned NOT NULL AUTO_INCREMENT,
    Device_ID bigint unsigned NOT NULL,
    ActOrder varchar(32),
    ActParam text,
    ActType varchar(8),
    ActEntity varchar(64),
    Company_ID bigint,
    ExecuteResult varchar(8) DEFAULT '0',
    CreateTime datetime,
    ExecuteTime datetime,
    Memo varchar(64),
    PRIMARY KEY (ID),
    KEY ix_device_memo (Device_ID, Memo)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE xs_valve_receipt (
    memo varchar(64) NOT NULL,
    control_log_id bigint NOT NULL,
    legacy_log_id bigint unsigned NULL,
    device_id bigint unsigned NULL,
    payload_hash varchar(64) NOT NULL,
    created_at datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (memo),
    UNIQUE KEY ux_valve_receipt_legacy_log (legacy_log_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
INSERT INTO yw_d_controller_tbl (ID, Name) VALUES (500001, '一号阀'), (500002, '二号阀');
"@ | Set-Content -LiteralPath $seedMy -Encoding utf8
    Get-Content -LiteralPath $seedMy -Raw | & $mysql --protocol=tcp --default-character-set=utf8mb4 -h 127.0.0.1 -P 3307 -u root $myDb
    if ($LASTEXITCODE -ne 0) { throw 'MySQL 种子失败' }

    Write-Host '[s4-03] 场景 A:双 Relay 竞争与影子核对'
    $a = Start-Relay 'A' 'idempotent' $true
    Wait-Schema
    $b = Start-Relay 'B' 'idempotent' $false
    Start-Sleep -Seconds 2

    $cmd1 = Invoke-Psql $pgDb "INSERT INTO control_logs (device_id, act_order, create_time) VALUES (1,'AC-OPEN',(now() AT TIME ZONE 'Asia/Shanghai')) RETURNING id"
    Wait-Until { (Invoke-Psql $pgDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd1") -eq 'sent' } 20 'A:命令落老库'
    $legacyA = Invoke-MySql "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Memo='XS-$cmd1'"
    $receiptA = Invoke-MySql "SELECT COUNT(*) FROM xs_valve_receipt WHERE memo='XS-$cmd1'"
    if ($legacyA -ne '1' -or $receiptA -ne '1') { throw "A:幂等失败 legacy=$legacyA receipt=$receiptA" }

    $simDll = Join-Path $repo "tests/XsBigData.Migrator.ValveSim/bin/$Configuration/net10.0/XsBigData.Migrator.ValveSim.dll"
    & dotnet $simDll --mysql "Server=127.0.0.1;Port=3307;User ID=root;Password=;Database=$myDb;SslMode=None" --delay 0.2 |
        Tee-Object -FilePath (Join-Path $output 'sim-a.log') | Out-Null
    Wait-Until { (Invoke-Psql $pgDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd1") -eq 'confirmed' } 20 'A:回执落账'
    $resultA = Invoke-Psql $pgDb "SELECT execute_result || '|' || (executed_at IS NOT NULL)::text || '|' || (SELECT on_off::text FROM control_devices WHERE id=1) FROM control_logs WHERE id=$cmd1"
    if ($resultA -ne '1|true|true') { throw "A:回执结果异常 $resultA" }
    $summary.scenarios.Add([ordered]@{ name = 'A-双Relay幂等'; commandId = $cmd1; legacyLogs = $legacyA; receipts = $receiptA; result = $resultA })

    Write-Host '[s4-03] 场景 B:单 Relay 接管'
    $cmd2 = Invoke-Psql $pgDb "INSERT INTO control_logs (device_id, act_order, create_time) VALUES (1,'AC-CLOSE',(now() AT TIME ZONE 'Asia/Shanghai')) RETURNING id"
    Start-Sleep -Seconds 1
    Stop-Relay $a
    Start-Sleep -Seconds 3
    & dotnet $simDll --mysql "Server=127.0.0.1;Port=3307;User ID=root;Password=;Database=$myDb;SslMode=None" --delay 0.1 |
        Tee-Object -FilePath (Join-Path $output 'sim-b.log') | Out-Null
    Wait-Until { (Invoke-Psql $pgDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd2") -eq 'confirmed' } 20 'B:接管后回执'
    $resultB = Invoke-Psql $pgDb "SELECT execute_result || '|' || (SELECT on_off::text FROM control_devices WHERE id=1) FROM control_logs WHERE id=$cmd2"
    if ($resultB -ne '1|false') { throw "B:接管结果异常 $resultB" }
    if (-not $b.HasExited) { $summary.scenarios.Add([ordered]@{ name = 'B-单Relay接管'; commandId = $cmd2; result = $resultB; takeover = 'B' }) }
    Stop-Relay $b

    Write-Host '[s4-03] 场景 C:保守模式(无收件表,资格一次性)'
    Invoke-MySql "DROP TABLE xs_valve_receipt" | Out-Null
    $c = Start-Relay 'C' 'conservative' $false
    $d = Start-Relay 'D' 'conservative' $false
    Start-Sleep -Seconds 2
    $cmd3 = Invoke-Psql $pgDb "INSERT INTO control_logs (device_id, act_order, create_time) VALUES (2,'AC-OPEN',(now() AT TIME ZONE 'Asia/Shanghai')) RETURNING id"
    Wait-Until { (Invoke-Psql $pgDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd3") -eq 'sent' } 20 'C:保守派发'
    Start-Sleep -Seconds 3
    $legacyC = Invoke-MySql "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Memo='XS-$cmd3'"
    if ($legacyC -ne '1') { throw "C:保守路径出现重复日志 legacy=$legacyC" }
    & dotnet $simDll --mysql "Server=127.0.0.1;Port=3307;User ID=root;Password=;Database=$myDb;SslMode=None" --delay 0.1 |
        Tee-Object -FilePath (Join-Path $output 'sim-c.log') | Out-Null
    Wait-Until { (Invoke-Psql $pgDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd3") -eq 'confirmed' } 20 'C:保守回执'
    $summary.scenarios.Add([ordered]@{ name = 'C-保守模式唯一发送'; commandId = $cmd3; legacyLogs = $legacyC })
    Stop-Relay $c
    Stop-Relay $d

    Write-Host '[s4-03] 场景 D:备份恢复后命令身份不复用'
    $maxBefore = Invoke-Psql $pgDb "SELECT max(id) FROM control_logs"
    $dump = Join-Path $output 'control-plane.dump.sql'
    & $pgDump -h 127.0.0.1 -U postgres -d $pgDb --no-owner --no-privileges --inserts -f $dump | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'pg_dump 失败' }
    Invoke-Psql 'postgres' "CREATE DATABASE $pgRestoreDb TEMPLATE template0 ENCODING 'UTF8'" | Out-Null
    Invoke-PsqlFile $pgRestoreDb $dump
    $e = Start-Relay 'E' 'conservative' $false $pgRestoreDb
    Start-Sleep -Seconds 2
    $cmd4 = Invoke-Psql $pgRestoreDb "INSERT INTO control_logs (device_id, act_order, create_time) VALUES (1,'AC-OPEN',(now() AT TIME ZONE 'Asia/Shanghai')) RETURNING id"
    if ([int64]$cmd4 -le [int64]$maxBefore) { throw "D:恢复后命令号复用 $cmd4 <= $maxBefore" }
    Wait-Until { (Invoke-Psql $pgRestoreDb "SELECT state FROM control.valve_dispatch_intent WHERE control_log_id=$cmd4") -eq 'sent' } 20 'D:恢复库派发'
    $memoD = Invoke-MySql "SELECT COUNT(*) FROM yw_c_control_log_tbl WHERE Memo='XS-$cmd4'"
    if ($memoD -ne '1') { throw "D:恢复后日志数量异常 $memoD" }
    $summary.scenarios.Add([ordered]@{ name = 'D-恢复后身份'; commandId = $cmd4; maxBefore = $maxBefore; legacyLogs = $memoD })
    Stop-Relay $e

    $evidence = Join-Path $output 'evidence.txt'
    @(
        '== PG control_logs =='
        (Invoke-Psql $pgDb "SELECT id||'|'||act_order||'|'||COALESCE(execute_result,'')||'|'||COALESCE(dispatched_at::text,'')||'|'||COALESCE(executed_at::text,'')||'|'||COALESCE(dispatch_hold_reason,'') FROM control_logs ORDER BY id")
        '== PG valve_dispatch_intent =='
        (Invoke-Psql $pgDb "SELECT control_log_id||'|'||mode||'|'||state||'|'||COALESCE(legacy_log_id::text,'')||'|'||attempts FROM control.valve_dispatch_intent ORDER BY intent_id")
        '== PG worker_instance =='
        (Invoke-Psql $pgDb "SELECT instance_id||'|'||kind||'|'||heartbeat_at::text FROM control.worker_instance ORDER BY instance_id")
        '== PG restored control_logs (副本) =='
        (Invoke-Psql $pgRestoreDb "SELECT id||'|'||act_order||'|'||COALESCE(execute_result,'')||'|'||COALESCE(dispatched_at::text,'') FROM control_logs ORDER BY id")
        '== MySQL legacy control log =='
        (Invoke-MySql "SELECT CONCAT(ID,'|',Device_ID,'|',COALESCE(Memo,''),'|',COALESCE(ExecuteResult,''),'|',COALESCE(ExecuteTime,'')) FROM yw_c_control_log_tbl ORDER BY ID")
    ) | Set-Content -LiteralPath $evidence -Encoding utf8

    $summary.finishedAt = (Get-Date).ToString('s')
    $summary | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $output 'summary.json') -Encoding utf8
    Write-Host "[s4-03] 通过,证据目录: $output"
}
finally {
    foreach ($process in $relays) { Stop-Relay $process }
    $env:ConnectionStrings__Default = $null
    $env:ConnectionStrings__LegacyMySql = $null
    $env:Control__Valve__Enabled = $null
    $env:Control__Valve__Mode = $null
    $env:Control__Valve__PollSeconds = $null
    $env:Control__Valve__ReceiptTimeoutSeconds = $null
    $env:Control__MigrateOnStart = $null
    $env:Control__WorkerInstanceId = $null
    try { Invoke-Psql 'postgres' "DROP DATABASE IF EXISTS $pgDb WITH (FORCE)" | Out-Null } catch { }
    try { Invoke-Psql 'postgres' "DROP DATABASE IF EXISTS $pgRestoreDb WITH (FORCE)" | Out-Null } catch { }
    try { & $mysql --protocol=tcp --default-character-set=utf8mb4 -h 127.0.0.1 -P 3307 -u root -e "DROP DATABASE IF EXISTS $myDb" | Out-Null } catch { }
    Pop-Location
}
