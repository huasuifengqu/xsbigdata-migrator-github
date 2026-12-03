# S0-02:启动仓库内独立 MySQL 夹具实例(默认 3307),与系统 MySQL 服务(3306)互不影响。
# 数据目录 artifacts/mysql-dev/data 仅本机使用,已在 .gitignore 忽略;首次运行自动 initialize-insecure。
param(
    [int]$Port = 3307,
    [string]$MysqlHome = "C:\Program Files\MySQL\MySQL Server 9.7"
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$root = Join-Path $repo 'artifacts\mysql-dev'
$data = Join-Path $root 'data'
$errLog = Join-Path $root 'mysqld.err'
$mysqld = Join-Path $MysqlHome 'bin\mysqld.exe'
$mysql = Join-Path $MysqlHome 'bin\mysql.exe'
$mysqladmin = Join-Path $MysqlHome 'bin\mysqladmin.exe'

if (-not (Test-Path $mysqld)) {
    throw "找不到 mysqld:$mysqld(可用 -MysqlHome 指定)"
}

New-Item -ItemType Directory -Force -Path $root | Out-Null

$client = [System.Net.Sockets.TcpClient]::new()
try {
    $client.Connect('127.0.0.1', $Port)
    Write-Host "[mysql-dev] 端口 $Port 已在监听,复用现有实例"
    exit 0
}
catch {
    # 端口空闲,继续启动
}
finally {
    $client.Dispose()
}

if (-not (Test-Path (Join-Path $data 'mysql'))) {
    Write-Host "[mysql-dev] 初始化数据目录 $data"
    # Start-Process 的 ArgumentList 不做引号转义,含空格路径必须显式加引号
    $initArgs = "--initialize-insecure --basedir=`"$MysqlHome`" --datadir=`"$data`""
    $init = Start-Process -FilePath $mysqld -ArgumentList $initArgs -Wait -PassThru -NoNewWindow
    if ($init.ExitCode -ne 0) {
        throw "MySQL 数据目录初始化失败(退出码 $($init.ExitCode)),见 $errLog"
    }
}

$serverArgs = "--basedir=`"$MysqlHome`" --datadir=`"$data`" --port=$Port --bind-address=127.0.0.1 " +
    "--mysqlx=0 --log-error=`"$errLog`" --pid-file=`"$(Join-Path $root 'mysqld.pid')`""
Start-Process -FilePath $mysqld -ArgumentList $serverArgs -WindowStyle Hidden | Out-Null

$ready = $false
for ($i = 0; $i -lt 120; $i++) {
    & $mysqladmin --protocol=tcp -h 127.0.0.1 -P $Port -u root ping 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) {
        $ready = $true
        break
    }
    Start-Sleep -Milliseconds 500
}

if (-not $ready) {
    throw "MySQL 夹具启动失败(端口 $Port),见 $errLog"
}

# 空密码 root 仅限本机一次性测试实例;补齐 TCP 回环账号,避免 host 匹配差异
& $mysql --protocol=tcp -h 127.0.0.1 -P $Port -u root -e "CREATE USER IF NOT EXISTS 'root'@'127.0.0.1' IDENTIFIED BY ''; GRANT ALL PRIVILEGES ON *.* TO 'root'@'127.0.0.1' WITH GRANT OPTION; FLUSH PRIVILEGES;" 2>$null

Write-Host "[mysql-dev] 就绪:Server=127.0.0.1;Port=$Port;User ID=root;Password=;"
