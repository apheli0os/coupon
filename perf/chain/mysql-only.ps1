param(
    [ValidateRange(1,5000)][int]$Rate = 500,
    [ValidateRange(1,180)][int]$Seconds = 60,
    [ValidateRange(1,5)][int]$Rounds = 2,
    [string]$JdkHome = $env:JAVA_HOME,
    [double]$ReserveGiB = 4.5,
    [string]$Result = "perf/chain/mysql-only-results.json"
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
if ($Rate * $Seconds -gt 94500 -or $ReserveGiB -lt 4.5) { throw "Invalid stage size or memory reserve" }
if (!(Test-Path (Join-Path $JdkHome 'release')) -or (Get-Content -Raw (Join-Path $JdkHome 'release')) -notmatch 'JAVA_VERSION="17[."]') {
    throw "Specify -JdkHome for JDK 17"
}
function Get-FreeGiB {
    return (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
}
if ((Get-FreeGiB) -lt ($ReserveGiB + 0.7)) { throw "Insufficient memory for the JDBC benchmark" }
$name = 'mall-chain-bench-mysql-1'
$identity = & docker inspect -f '{{ index .Config.Labels "com.docker.compose.project" }}/{{ index .Config.Labels "com.docker.compose.service" }}/{{.State.Status}}' $name
if ($LASTEXITCODE -ne 0 -or $identity -ne 'mall-chain-bench/mysql/running') { throw "Expected running isolated chain MySQL" }
$portMap = & docker port $name 3306/tcp
if ($LASTEXITCODE -ne 0 -or $portMap -notmatch '^127\.0\.0\.1:(\d+)$') { throw "Expected a loopback MySQL port" }
$env:MALL_BASELINE_PORT = $matches[1]
$benchState = & (Join-Path $PSScriptRoot 'state-path.ps1')
$secrets = ConvertFrom-StringData (Get-Content -LiteralPath (Join-Path $benchState 'local.env') -Raw)
$env:MALL_BASELINE_DB_PASSWORD = $secrets['BENCH_DB_PASSWORD']
$env:MALL_BASELINE_JWT = $secrets['BENCH_JWT_SECRET']
$env:JAVA_HOME = $JdkHome
$env:MAVEN_OPTS = '-Xmx256m -XX:MaxMetaspaceSize=192m -XX:ActiveProcessorCount=2 -Dsun.net.httpserver.nodelay=true'
$env:BENCH_FREE_GIB = $ReserveGiB.ToString([cultureinfo]::InvariantCulture)
$env:MALL_SQL_BASELINE = '1'
$env:MALL_BASELINE_RATE = "$Rate"
$env:MALL_BASELINE_SECONDS = "$Seconds"
$env:MALL_BASELINE_ROUNDS = "$Rounds"
$env:MALL_BASELINE_DRIVER = Join-Path $PSScriptRoot 'mysql-only-driver.cjs'
$runId = [Guid]::NewGuid().ToString('N')
$env:MALL_BASELINE_SCRATCH = Join-Path $root ("target/sql-baseline-" + $runId)
[void][IO.Directory]::CreateDirectory($env:MALL_BASELINE_SCRATCH)
$env:MALL_BASELINE_RESULT = Join-Path $env:MALL_BASELINE_SCRATCH 'report.json'
$env:MALL_BASELINE_SCHEMA = 'mall_baseline_' + $runId
$build = $null
$minFree = Get-FreeGiB
try {
    $build = Start-Process -FilePath (Get-Command mvn.cmd).Source -WorkingDirectory $root -WindowStyle Hidden -PassThru `
        -ArgumentList @('-o','-q','-pl','mall-order-service','-am','-Dtest=MysqlOrderBaselineTest','-Dsurefire.failIfNoSpecifiedTests=false',
            '-DforkCount=0','test') -RedirectStandardOutput (Join-Path $env:MALL_BASELINE_SCRATCH 'maven.log') `
        -RedirectStandardError (Join-Path $env:MALL_BASELINE_SCRATCH 'errors.log')
    do {
        $minFree = [Math]::Min($minFree, (Get-FreeGiB))
        if ($minFree -lt $ReserveGiB) { throw "Stopping the baseline at the training memory reserve" }
    } while (!$build.WaitForExit(2000))
    if ($build.ExitCode -ne 0 -or !(Test-Path -LiteralPath $env:MALL_BASELINE_RESULT)) {
        Get-Content (Join-Path $env:MALL_BASELINE_SCRATCH 'maven.log') -Tail 35
        throw "SQL baseline failed"
    }
    $data = Get-Content -Raw $env:MALL_BASELINE_RESULT | ConvertFrom-Json
    $data | Add-Member -NotePropertyName 'minimumFreeHostGiB' -NotePropertyValue ([Math]::Round($minFree,2))
    $resultPath = if ([IO.Path]::IsPathRooted($Result)) { $Result } else { Join-Path $root $Result }
    [IO.File]::WriteAllText($resultPath, ($data | ConvertTo-Json -Depth 12))
} finally {
    if ($null -ne $build -and !$build.HasExited) { & taskkill.exe /PID $build.Id /T /F | Out-Null }
    if ($env:MALL_BASELINE_SCHEMA -ne ("mall_baseline_" + $runId) -or $runId -notmatch '^[a-f0-9]{32}$') { throw "Unexpected cleanup schema" }
    "DROP DATABASE IF EXISTS $env:MALL_BASELINE_SCHEMA" | & docker exec -i $name sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot'
    if ($LASTEXITCODE -ne 0) { throw "Isolated schema cleanup failed" }
    $path = (Resolve-Path -LiteralPath $env:MALL_BASELINE_SCRATCH).Path
    if ((Split-Path -Parent $path) -eq (Join-Path $root 'target') -and (Split-Path -Leaf $path) -eq ("sql-baseline-" + $runId)) {
        Remove-Item -LiteralPath $path -Recurse -Force
    }
}
