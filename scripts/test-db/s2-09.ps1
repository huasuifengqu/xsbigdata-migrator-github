# Start disposable loopback databases and run the S2-09 acceptance suite.
[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')][string]$Configuration = 'Release',
    [string]$OutputDirectory,
    [switch]$FullSuite
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $repo "artifacts/s2-09-$([DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss'))-$PID"
}
$output = (New-Item -ItemType Directory -Path $OutputDirectory -Force).FullName
if (Get-ChildItem -LiteralPath $output -Force) { throw "输出目录应为空: $output" }
$scratch = [IO.Directory]::CreateTempSubdirectory('xsb-s209-').FullName
$suffix = [Guid]::NewGuid().ToString('N').Substring(0, 12)
$pgName = "xsb-s209-pg-$suffix"
$myName = "xsb-s209-mysql-$suffix"
$password = [Guid]::NewGuid().ToString('N')
$created = [Collections.Generic.List[string]]::new()
$envNames = 'XSBIGDATA_TEST_PG', 'XSBIGDATA_TEST_MYSQL', 'XSBIGDATA_TEST_WORKER_DLL',
    'XSBIGDATA_TEST_WORKER_HOST_DLL', 'XSBIGDATA_S209_LEGACY_DLL', 'XSBIGDATA_S209_EVIDENCE'
$previous = @{}
foreach ($name in $envNames) { $previous[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program 退出码 $LASTEXITCODE" }
}

function Get-BindingPort([string]$Container, [string]$InternalPort) {
    $binding = Invoke-Checked docker @('port', $Container, "$InternalPort/tcp")
    if ($binding -notmatch '^127\.0\.0\.1:(\d+)$') { throw "无效的容器映射: $binding" }
    return $Matches[1]
}

function Wait-Database([string]$Container, [string[]]$Probe) {
    for ($i = 0; $i -lt 90; $i++) {
        $version = & docker exec $Container @Probe 2>$null
        if ($LASTEXITCODE -eq 0 -and $version) { return $version }
        Start-Sleep -Seconds 1
    }
    throw "数据库容器未就绪: $Container"
}

Push-Location $repo
try {
    $legacyRevision = '5fba48f'
    $legacyArchive = Join-Path $scratch 'legacy.zip'
    $legacy = (New-Item -ItemType Directory -Path (Join-Path $scratch 'legacy')).FullName
    Invoke-Checked git @('archive', '--format=zip', "--output=$legacyArchive", $legacyRevision)
    Expand-Archive -LiteralPath $legacyArchive -DestinationPath $legacy
    Invoke-Checked dotnet @('build', (Join-Path $legacy 'XsBigData.Migrator.csproj'), '-c', $Configuration) |
        Tee-Object -FilePath (Join-Path $output 'legacy-build.log')
    Invoke-Checked dotnet @('build', 'XsBigData.Migrator.slnx', '-c', $Configuration) |
        Tee-Object -FilePath (Join-Path $output 'shadow-build.log')

    Invoke-Checked docker @('run', '-d', '--rm', '--name', $pgName, '-e', "POSTGRES_PASSWORD=$password",
        '-p', '127.0.0.1::5432', 'postgres:18-alpine') | Out-Null
    $created.Add($pgName)
    Invoke-Checked docker @('run', '-d', '--rm', '--name', $myName, '-e', "MYSQL_ROOT_PASSWORD=$password",
        '-e', 'MYSQL_ROOT_HOST=%', '-p', '127.0.0.1::3306', 'mysql:5.7.44', '--log-bin=mysql-bin',
        '--server-id=291', '--binlog-format=ROW', '--binlog-row-image=FULL') | Out-Null
    $created.Add($myName)
    $pgPort = Get-BindingPort $pgName '5432'
    $myPort = Get-BindingPort $myName '3306'
    $pgVersion = Wait-Database $pgName @('env', "PGPASSWORD=$password", 'psql', '-h', '127.0.0.1',
        '-U', 'postgres', '-d', 'postgres', '-Atc', 'select version()')
    $myVersion = Wait-Database $myName @('mysql', '--protocol=tcp', '-uroot', "-p$password", '-Nse',
        'SELECT VERSION(), @@log_bin, @@binlog_format, @@binlog_row_image')
    $env:XSBIGDATA_TEST_PG = "Host=127.0.0.1;Port=$pgPort;Username=postgres;Password=$password;Database=postgres;Timeout=15;Pooling=false"
    $env:XSBIGDATA_TEST_MYSQL = "Server=127.0.0.1;Port=$myPort;User ID=root;Password=$password;SslMode=None;Connection Timeout=15;Pooling=false"
    $env:XSBIGDATA_TEST_WORKER_DLL = Join-Path $repo "tests/XsBigData.Migrator.TestWorker/bin/$Configuration/net10.0/XsBigData.Migrator.TestWorker.dll"
    $env:XSBIGDATA_TEST_WORKER_HOST_DLL = Join-Path $repo "src/XsBigData.Migrator.Worker/bin/$Configuration/net10.0/XsBigData.Migrator.Worker.dll"
    $env:XSBIGDATA_S209_LEGACY_DLL = Join-Path $legacy "bin/$Configuration/net10.0/XsBigData.Migrator.dll"
    $env:XSBIGDATA_S209_EVIDENCE = $output
    if (-not (Test-Path -LiteralPath $env:XSBIGDATA_S209_LEGACY_DLL -PathType Leaf)) { throw '缺少旧版产物' }

    [ordered]@{
        timestampUtc = [DateTime]::UtcNow.ToString('O')
        shadow = (Invoke-Checked git @('rev-parse', 'HEAD'))
        changeSet = @(Invoke-Checked git @('status', '--porcelain'))
        legacy = (Invoke-Checked git @('rev-parse', $legacyRevision))
        sdk = (Invoke-Checked dotnet @('--version'))
        host = [Runtime.InteropServices.RuntimeInformation]::OSDescription
        logicalCpus = [Environment]::ProcessorCount
        docker = (Invoke-Checked docker @('version', '--format', '{{.Server.Version}}'))
        postgres = $pgVersion
        mysql = $myVersion
    } | ConvertTo-Json | Set-Content -Encoding utf8 -LiteralPath (Join-Path $output 'environment.json')

    $test = @('test', '--project', 'tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj',
        '-c', $Configuration, '--no-build', '--output', 'Detailed')
    if (-not $FullSuite) { $test += @('--filter-class', '*Phase2ShadowAcceptanceTests') }
    if ($FullSuite) {
        Invoke-Checked dotnet @('test', '--project', 'XsBigData.Migrator.Tests/XsBigData.Migrator.Tests.csproj',
            '-c', $Configuration, '--no-build', '--output', 'Detailed') |
            Tee-Object -FilePath (Join-Path $output 'unit-tests.log')
    }
    Invoke-Checked dotnet $test | Tee-Object -FilePath (Join-Path $output 'database-tests.log')
    Write-Host "证据目录 $output"
}
finally {
    foreach ($container in $created) {
        & docker stop $container | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Warning "容器清理失败: $container" }
    }
    foreach ($name in $envNames) { [Environment]::SetEnvironmentVariable($name, $previous[$name]) }
    Pop-Location
    $tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd([IO.Path]::DirectorySeparatorChar)
    $resolvedScratch = (Resolve-Path -LiteralPath $scratch).Path
    if ((Split-Path -Parent $resolvedScratch) -eq $tempRoot -and (Split-Path -Leaf $resolvedScratch) -like 'xsb-s209-*') {
        Remove-Item -LiteralPath $resolvedScratch -Recurse -Force
    }
}
