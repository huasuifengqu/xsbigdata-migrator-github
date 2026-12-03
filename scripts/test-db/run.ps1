# S0-02:一条命令完成"建库 → 冒烟/回归 → 清理"。
# 每个测试用随机库名并在用例结束删除;连续执行两次结果一致。
param(
    [string]$Configuration = 'Release',
    [switch]$SkipMySql
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

if (-not $SkipMySql) {
    & (Join-Path $PSScriptRoot 'start-mysql-dev.ps1')
}

if (-not $env:XSBIGDATA_TEST_PG) {
    $env:XSBIGDATA_TEST_PG = 'Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres;Database=postgres;Timeout=15;Pooling=false'
}
if (-not $env:XSBIGDATA_TEST_MYSQL) {
    $env:XSBIGDATA_TEST_MYSQL = 'Server=127.0.0.1;Port=3307;User ID=root;Password=;Connection Timeout=15;Pooling=false'
}

$solution = Join-Path $repo 'XsBigData.Migrator.slnx'
$tests = Join-Path $repo 'tests\XsBigData.Migrator.DbTests\XsBigData.Migrator.DbTests.csproj'
$workerDll = Join-Path $repo "tests\XsBigData.Migrator.TestWorker\bin\$Configuration\net10.0\XsBigData.Migrator.TestWorker.dll"

Write-Host "[test-db] 构建 $solution ($Configuration)"
& dotnet build $solution -c $Configuration
if ($LASTEXITCODE -ne 0) {
    throw "构建失败(退出码 $LASTEXITCODE)"
}

$env:XSBIGDATA_TEST_WORKER_DLL = $workerDll

$psql = 'C:\Program Files\PostgreSQL\18\bin\psql.exe'
if (Test-Path $psql) {
    $env:PGPASSWORD = 'postgres'
    $pgVersion = & $psql -h 127.0.0.1 -U postgres -d postgres -tAc 'select version()' 2>$null
    Write-Host "[test-db] PG:$pgVersion"
}

$mysql = 'C:\Program Files\MySQL\MySQL Server 9.7\bin\mysql.exe'
if (Test-Path $mysql) {
    $myVersion = & $mysql --protocol=tcp -h 127.0.0.1 -P 3307 -u root -N -e 'select version()' 2>$null
    Write-Host "[test-db] MySQL(本地夹具):$myVersion"
}

Write-Host "[test-db] 运行数据库集成测试"
& dotnet test $tests -c $Configuration --no-build --logger "console;verbosity=normal"
if ($LASTEXITCODE -ne 0) {
    throw "数据库测试失败(退出码 $LASTEXITCODE)"
}

Write-Host "[test-db] 完成:随机库已由夹具删除,可重复执行"
