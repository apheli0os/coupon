param(
    [double]$ReserveGiB = 4.5,
    [string]$Result = "perf/shards/order-shard-results.json",
    [string]$JdkHome = $env:JAVA_HOME,
    [switch]$VerifyUpgrade
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
if ($ReserveGiB -lt 4.5) { throw "Keep at least 4.5 GiB available" }
if (!(Test-Path (Join-Path $JdkHome "release")) -or
    (Get-Content -Raw (Join-Path $JdkHome "release")) -notmatch 'JAVA_VERSION="17[."]') {
    throw "Pass -JdkHome pointing to JDK 17, the supported project runtime"
}
$env:JAVA_HOME = $JdkHome
$windowsHost = $env:OS -eq 'Windows_NT'
function Get-FreeGiB {
    if ($windowsHost) { return (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB }
    $available = Select-String -Path /proc/meminfo -Pattern '^MemAvailable:\s+(\d+) kB$'
    if (!$available) { throw 'Cannot determine available host memory' }
    return [double]$available.Matches[0].Groups[1].Value / 1MB
}
if ((Get-FreeGiB) -lt ($ReserveGiB + 1.25)) { throw "Insufficient idle memory for MySQL and a bounded JVM" }
$runId = [Guid]::NewGuid().ToString('N')
$name = "mall-shard-proof-$runId"
$env:MYSQL_ROOT_PASSWORD = [Guid]::NewGuid().ToString('N')
$env:MALL_SHARD_DRILL_SECRET = $env:MYSQL_ROOT_PASSWORD
$resultPath = [IO.Path]::GetFullPath((Join-Path $root $Result))
$env:MAVEN_OPTS = "-Xmx288m -XX:MaxMetaspaceSize=224m -XX:ActiveProcessorCount=2 -Duser.timezone=America/Denver"
$scratch = Join-Path $root ("target/shard-proof-" + $runId)
[void][IO.Directory]::CreateDirectory($scratch)
$env:MALL_SHARD_DRILL_RESULT = Join-Path $scratch "evidence.json"
$started = $false
$minFree = Get-FreeGiB
function Invoke-BoundedCheck([string]$Command, [string[]]$CommandArgs, [string]$Label) {
    $stdout = Join-Path $scratch "$Label.log"
    $stderr = Join-Path $scratch "$Label-errors.log"
    $options = @{
        FilePath = (Get-Command $Command -CommandType Application | Select-Object -First 1).Source
        ArgumentList = $CommandArgs
        WorkingDirectory = $root
        PassThru = $true
        RedirectStandardOutput = $stdout
        RedirectStandardError = $stderr
    }
    if ($windowsHost) { $options.WindowStyle = 'Hidden' }
    $child = Start-Process @options
    try {
        do {
            $free = Get-FreeGiB
            $script:minFree = [Math]::Min($script:minFree, $free)
            if ($free -lt $ReserveGiB) { throw "Host memory reserve reached during $Label" }
        } while (!$child.WaitForExit(500))
        $child.WaitForExit()
        if ($child.ExitCode -ne 0) {
            Get-Content -LiteralPath $stdout -Tail 42
            Get-Content -LiteralPath $stderr -Tail 12
            throw "$Label failed with exit code $($child.ExitCode)"
        }
        if ($Label -like 'migration*') { Get-Content -LiteralPath $stdout }
    } finally {
        if (!$child.HasExited) {
            if ($windowsHost) { & taskkill.exe /PID $child.Id /T /F | Out-Null }
            else { $child.Kill($true) }
            $child.WaitForExit()
        }
        $child.Dispose()
    }
}
Push-Location $root
try {
    & docker run --pull never -d --name $name --memory 512m --memory-swap 512m --cpus 1 --pids-limit 180 `
        --tmpfs '/var/lib/mysql:rw,nosuid,size=320m,mode=1777' -p '127.0.0.1::3306' `
        -e MYSQL_ROOT_PASSWORD -e MYSQL_ROOT_HOST=% mysql:8.0 --skip-log-bin --innodb-doublewrite=0 `
        --innodb-buffer-pool-size=64M --innodb-redo-log-capacity=16M --performance-schema=OFF --max-connections=48
    if ($LASTEXITCODE -ne 0) { throw "MySQL could not start" }
    $started = $true
    $portMap = & docker port $name 3306/tcp
    if ($LASTEXITCODE -ne 0 -or $portMap -notmatch '^127\.0\.0\.1:(\d+)$') { throw "Unexpected port mapping" }
    $env:MALL_SHARD_DRILL_PORT = $matches[1]
    $ready = $false
    for ($i = 0; $i -lt 60; $i++) {
        if ((Get-FreeGiB) -lt $ReserveGiB) { throw "Memory reserve reached during database startup" }
        $probe = & docker exec $name sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --protocol=tcp -h127.0.0.1 -uroot -Nse "SELECT 1"' 2>&1
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        if ((& docker inspect -f '{{.State.Running}}' $name) -ne 'true') { throw "MySQL exited: $probe" }
        Start-Sleep -Seconds 1
    }
    if (!$ready) { throw "MySQL readiness timed out: $probe" }
    if ($VerifyUpgrade) {
        $python = if ($windowsHost) { 'python.exe' } else { 'python3' }
        Invoke-BoundedCheck $python @('-B', 'sql/migration-v7-test.py', '--mysql-container', $name) 'migration'
        Invoke-BoundedCheck $python @('-B', 'sql/migration-v8-test.py', '--mysql-container', $name) 'migration-indexes'
        Invoke-BoundedCheck $python @('-B', 'sql/migration-v12-test.py', '--mysql-container', $name) 'settlement-template-index'
    }
    foreach ($file in @("sql/init.sql", "sql/sharding-init.sql")) {
        Get-Content -Encoding UTF8 -Raw $file | & docker exec -i $name sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot --default-character-set=utf8mb4'
        if ($LASTEXITCODE -ne 0) { throw "Initialization failed in $file" }
    }
    $guard = "CREATE DATABASE mall_shard_drill; CREATE TABLE mall_shard_drill.guard(nonce CHAR(32)); " +
        "INSERT INTO mall_shard_drill.guard VALUES('$env:MYSQL_ROOT_PASSWORD');"
    $guard | & docker exec -i $name sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
    if ($LASTEXITCODE -ne 0) { throw "Could not place disposable database guard" }
    $maven = if ($windowsHost) { 'mvn.cmd' } else { 'mvn' }
    $tests = if ($VerifyUpgrade) { 'OrderShardAcceptanceTest,ReconciliationIndexFlywayTest' } else { 'OrderShardAcceptanceTest' }
    $mavenArgs = @('-q', '-pl', 'mall-order-service', '-am', "-Dtest=$tests",
        '-Dsurefire.failIfNoSpecifiedTests=false', '-DforkCount=0', 'test')
    if ($VerifyUpgrade) { $mavenArgs = @("-Dsurefire.reportNameSuffix=$runId") + $mavenArgs }
    if ($env:GITHUB_ACTIONS -ne 'true') { $mavenArgs = @('-o') + $mavenArgs }
    $previousReconciliationPort = $env:MALL_RECONCILIATION_MYSQL_PORT
    $previousReconciliationPassword = $env:MALL_RECONCILIATION_MYSQL_PASSWORD
    try {
        if ($VerifyUpgrade) {
            $env:MALL_RECONCILIATION_MYSQL_PORT = $env:MALL_SHARD_DRILL_PORT
            $env:MALL_RECONCILIATION_MYSQL_PASSWORD = $env:MYSQL_ROOT_PASSWORD
        }
        Invoke-BoundedCheck $maven $mavenArgs 'sharding'
    } finally {
        if ($VerifyUpgrade) {
            $env:MALL_RECONCILIATION_MYSQL_PORT = $previousReconciliationPort
            $env:MALL_RECONCILIATION_MYSQL_PASSWORD = $previousReconciliationPassword
        }
    }
    $verifiedReconciliationIndexUpgrade = $false
    if ($VerifyUpgrade) {
        & (Join-Path $PSScriptRoot 'verify-reconciliation-flyway-report.ps1') -RepoRoot $root -RunId $runId
        $verifiedReconciliationIndexUpgrade = $true
    }
    if (!(Test-Path -LiteralPath $env:MALL_SHARD_DRILL_RESULT)) { throw "Missing acceptance evidence" }
    $resultData = Get-Content -Raw $env:MALL_SHARD_DRILL_RESULT | ConvertFrom-Json
    $resultData | Add-Member -NotePropertyName "minimumFreeHostGiB" -NotePropertyValue ([Math]::Round($minFree, 2))
    $resultData | Add-Member -NotePropertyName "verifiedV7Upgrade" -NotePropertyValue ([bool]$VerifyUpgrade)
    $resultData | Add-Member -NotePropertyName "verifiedSettlementTemplateIndexUpgrade" -NotePropertyValue ([bool]$VerifyUpgrade)
    $resultData | Add-Member -NotePropertyName "verifiedReconciliationIndexUpgrade" -NotePropertyValue $verifiedReconciliationIndexUpgrade
    $resultData | Add-Member -NotePropertyName "completedUtc" -NotePropertyValue ([DateTime]::UtcNow.ToString("o"))
    [IO.File]::WriteAllText($resultPath, ($resultData | ConvertTo-Json -Depth 10))
} finally {
    if ($started) { & docker rm -f $name | Out-Null }
    $path = (Resolve-Path -LiteralPath $scratch).Path
    if ((Split-Path -Parent $path) -eq (Join-Path $root 'target') -and (Split-Path -Leaf $path) -eq ("shard-proof-" + $runId)) {
        Remove-Item -LiteralPath $path -Recurse -Force
    }
    Pop-Location
}
