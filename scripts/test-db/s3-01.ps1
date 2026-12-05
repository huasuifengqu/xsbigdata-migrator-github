# Run the S3-01 replica rehearsals with fresh local databases and random credentials.
[CmdletBinding()]
param(
    [ValidateSet('Debug', 'Release')][string]$Configuration = 'Release',
    [string]$OutputDirectory,
    [switch]$FullSuite
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $repo "artifacts/s3-01-$([DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss'))-$PID"
}
$output = (New-Item -ItemType Directory -Path $OutputDirectory -Force).FullName
if (Get-ChildItem -LiteralPath $output -Force) { throw "输出目录应为空: $output" }
$scratch = [IO.Directory]::CreateTempSubdirectory('xsb-s301-').FullName
$suffix = [Guid]::NewGuid().ToString('N').Substring(0, 12)
$pg = "xsb-s301-pg-$suffix"
$mysql = "xsb-s301-my-$suffix"
$password = [Guid]::NewGuid().ToString('N')
$created = [Collections.Generic.List[string]]::new()
$envNames = 'XSBIGDATA_TEST_PG','XSBIGDATA_TEST_MYSQL','XSBIGDATA_TEST_WORKER_HOST_DLL','XSBIGDATA_TEST_WORKER_DLL',
    'XSBIGDATA_S301_PG_CONTAINER','XSBIGDATA_S301_EVIDENCE','XSBIGDATA_S301_LEGACY_BIN',
    'XSBIGDATA_S209_LEGACY_DLL','XSBIGDATA_S209_EVIDENCE'
$previous = @{}
foreach ($name in $envNames) { $previous[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-Checked([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program 退出码 $LASTEXITCODE" }
}

function Get-LocalPort([string]$Container, [string]$Target) {
    $binding = Invoke-Checked docker @('port', $Container, "$Target/tcp")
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
    $legacy = (New-Item -ItemType Directory -Path (Join-Path $scratch 'legacy')).FullName
    $archive = Join-Path $scratch 'legacy.zip'
    Invoke-Checked git @('archive','--format=zip',"--output=$archive",$legacyRevision)
    Expand-Archive -LiteralPath $archive -DestinationPath $legacy
    Invoke-Checked dotnet @('build',(Join-Path $legacy 'XsBigData.Migrator.csproj'),'-c',$Configuration) |
        Tee-Object -FilePath (Join-Path $output 'legacy-build.log')
    Invoke-Checked dotnet @('build','XsBigData.Migrator.slnx','-c',$Configuration) |
        Tee-Object -FilePath (Join-Path $output 'build.log')
    Invoke-Checked docker @('run','-d','--rm','--name',$pg,'-e',"POSTGRES_PASSWORD=$password",
        '-p','127.0.0.1::5432','postgres:18-alpine') | Out-Null
    $created.Add($pg)
    Invoke-Checked docker @('run','-d','--rm','--name',$mysql,'-e',"MYSQL_ROOT_PASSWORD=$password",
        '-e','MYSQL_ROOT_HOST=%','-p','127.0.0.1::3306','mysql:5.7.44',
        '--log-bin=mysql-bin','--server-id=301','--binlog-format=ROW','--binlog-row-image=FULL') | Out-Null
    $created.Add($mysql)
    $pgPort = Get-LocalPort $pg '5432'
    $myPort = Get-LocalPort $mysql '3306'
    $pgVersion = Wait-Database $pg @('env',"PGPASSWORD=$password",'psql','-h','127.0.0.1','-U','postgres','-d','postgres','-Atc','select version()')
    $myVersion = Wait-Database $mysql @('mysql','--protocol=tcp','-uroot',"-p$password",'-Nse','SELECT VERSION(), @@binlog_format, @@binlog_row_image')

    $env:XSBIGDATA_TEST_PG = "Host=127.0.0.1;Port=$pgPort;Username=postgres;Password=$password;Database=postgres;Timeout=15;Pooling=false"
    $env:XSBIGDATA_TEST_MYSQL = "Server=127.0.0.1;Port=$myPort;User ID=root;Password=$password;SslMode=None;Connection Timeout=15;Pooling=false"
    $env:XSBIGDATA_TEST_WORKER_HOST_DLL = Join-Path $repo "src/XsBigData.Migrator.Worker/bin/$Configuration/net10.0/XsBigData.Migrator.Worker.dll"
    $env:XSBIGDATA_S301_PG_CONTAINER = $pg
    $env:XSBIGDATA_S301_EVIDENCE = $output
    $env:XSBIGDATA_S301_LEGACY_BIN = Join-Path $legacy "bin/$Configuration/net10.0"
    [ordered]@{
        commit = (Invoke-Checked git @('rev-parse','HEAD'))
        legacy = (Invoke-Checked git @('rev-parse',$legacyRevision))
        changes = @(Invoke-Checked git @('-c','core.quotepath=false','status','--porcelain'))
        sdk = (Invoke-Checked dotnet @('--version'))
        postgres = $pgVersion
        mysql = $myVersion
        timestampUtc = [DateTime]::UtcNow.ToString('O')
    } | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $output 'environment.json') -Encoding utf8

    $databaseTests = @('test','--project','tests/XsBigData.Migrator.DbTests/XsBigData.Migrator.DbTests.csproj',
        '-c',$Configuration,'--no-build','--output','Detailed')
    if ($FullSuite) {
        $env:XSBIGDATA_TEST_WORKER_DLL = Join-Path $repo "tests/XsBigData.Migrator.TestWorker/bin/$Configuration/net10.0/XsBigData.Migrator.TestWorker.dll"
        $env:XSBIGDATA_S209_LEGACY_DLL = Join-Path $env:XSBIGDATA_S301_LEGACY_BIN 'XsBigData.Migrator.dll'
        $env:XSBIGDATA_S209_EVIDENCE = (New-Item -ItemType Directory -Path (Join-Path $output 's2-09')).FullName
        Invoke-Checked dotnet @('test','--project','XsBigData.Migrator.Tests/XsBigData.Migrator.Tests.csproj',
            '-c',$Configuration,'--no-build','--output','Detailed') |
            Tee-Object -FilePath (Join-Path $output 'unit-tests.log')
    }
    else {
        $databaseTests += @('--filter-class','*EtlCutoverRehearsalTests')
    }
    Invoke-Checked dotnet $databaseTests | Tee-Object -FilePath (Join-Path $output 'rehearsal.log')
    Write-Host "演练证据目录 $output"
}
finally {
    foreach ($container in $created) {
        & docker stop $container | Out-Null
        if ($LASTEXITCODE -ne 0) { Write-Warning "容器未能自动停止: $container" }
    }
    foreach ($name in $envNames) { [Environment]::SetEnvironmentVariable($name, $previous[$name]) }
    Pop-Location
    $tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd([IO.Path]::DirectorySeparatorChar)
    $resolved = (Resolve-Path -LiteralPath $scratch).Path
    if ((Split-Path -Parent $resolved) -eq $tempRoot -and (Split-Path -Leaf $resolved) -like 'xsb-s301-*') {
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
