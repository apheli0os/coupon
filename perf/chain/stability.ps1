param(
    [ValidateRange(1,10)][int]$Rounds = 3,
    [ValidateRange(15,180)][int]$Seconds = 60,
    [ValidateRange(0,25)][int]$InsertDelayMs = 0,
    [switch]$LegacyFetch
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$state = & (Join-Path $PSScriptRoot 'state-path.ps1')
$secretFile = Join-Path $state 'local.env'
$envNames = @('BENCH_DIAGNOSTICS','BENCH_FREE_GIB','BENCH_CALIBRATION_DIR','_JAVA_OPTIONS','MALL_ORDER_KAFKA_FETCH_MIN_BYTES','MALL_ORDER_KAFKA_FETCH_MAX_WAIT_MS')
$saved = @{}
foreach ($name in $envNames) { $saved[$name] = [Environment]::GetEnvironmentVariable($name) }
$label = if ($LegacyFetch) { 'legacy' } else { 'bounded' }
$runDir = Join-Path $state ("stability-{0}-{1}-{2}ms" -f (Get-Date -Format 'yyyyMMdd-HHmmssfff'),$label,$InsertDelayMs)
$passed = $true
Push-Location $repo
try {
    if (Test-Path -LiteralPath $secretFile) { throw 'An isolated environment is already active' }
    $env:BENCH_DIAGNOSTICS = '1'
    $reserve = [math]::Max(4.5, [double]$env:BENCH_FREE_GIB)
    $env:BENCH_FREE_GIB = $reserve.ToString([Globalization.CultureInfo]::InvariantCulture)
    $env:_JAVA_OPTIONS = '-Xms64m -Xmx224m -Xss512k -XX:MaxDirectMemorySize=96m'
    $env:MALL_ORDER_KAFKA_FETCH_MIN_BYTES = if ($LegacyFetch) { '1' } else { '8192' }
    $env:MALL_ORDER_KAFKA_FETCH_MAX_WAIT_MS = if ($LegacyFetch) { '500' } else { '60' }
    New-Item -ItemType Directory $runDir | Out-Null
    $env:BENCH_CALIBRATION_DIR = $runDir
    $hashes = [ordered]@{}
    foreach ($module in 'mall-gateway','mall-seckill-service','mall-order-service') {
        $hashes[$module] = (Get-FileHash -LiteralPath (Join-Path $repo "$module/target/$module-1.0.0-SNAPSHOT.jar")).Hash
    }
    [ordered]@{ rate = 500; seconds = $Seconds; warmup_rate = 300; warmup_seconds = 12
        fetch_min_bytes = $env:MALL_ORDER_KAFKA_FETCH_MIN_BYTES; fetch_max_wait_ms = $env:MALL_ORDER_KAFKA_FETCH_MAX_WAIT_MS
        insert_delay_ms = $InsertDelayMs; reserve_gib = $reserve; jar_sha256 = $hashes
    } | ConvertTo-Json -Depth 3 | Set-Content -Encoding utf8 (Join-Path $runDir 'settings.json')
    for ($round = 1; $round -le $Rounds; $round++) {
        $free = [double](node -p "require('node:os').freemem()/1024**3")
        if ($free -lt $reserve + 2.2) { throw "Insufficient startup memory: $free GiB" }
        if (Test-Path -LiteralPath $secretFile) { throw 'An isolated environment is already active' }
        $runId = [guid]::NewGuid()
        try {
            powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot 'environment.ps1') up -RunId $runId
            if ($LASTEXITCODE -ne 0) { throw 'Benchmark startup failed' }
            node perf/chain/capacity.cjs --rate=300 --seconds=12
            if ($LASTEXITCODE -ne 0) { throw 'Warmup failed' }
            $warm = (Get-Content -Raw (Join-Path $runDir 'calibration-300.json') | ConvertFrom-Json).stages[-1]
            if ($warm.settled.rows -ne $warm.outcomes.accepted -or $warm.settled.sold -ne $warm.outcomes.accepted) {
                throw 'Warmup orders did not settle'
            }
            $report = Join-Path $runDir 'calibration-500.json'
            $started = [DateTime]::UtcNow
            node perf/chain/capacity.cjs --rate=500 "--seconds=$Seconds" "--insert-delay-ms=$InsertDelayMs"
            $exitCode = $LASTEXITCODE
            if ((Test-Path $report) -and (Get-Item $report).LastWriteTimeUtc -ge $started) {
                Copy-Item -LiteralPath $report -Destination (Join-Path $runDir "round-$round.json")
            }
            if ($exitCode -ne 0) { throw 'Stage was interrupted' }
            $row = (Get-Content -Raw (Join-Path $runDir "round-$round.json") | ConvertFrom-Json).stages[-1]
            if (!$row.passes) { $passed = $false }
        } finally {
            if (Test-Path -LiteralPath $secretFile) {
                powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot 'environment.ps1') down -RunId $runId
                if ($LASTEXITCODE -ne 0) { throw 'Benchmark cleanup failed' }
            }
        }
    }
    Write-Output "Reports saved in $runDir"
    if (!$passed) { throw 'At least one completed round missed a service objective' }
} finally {
    foreach ($name in $envNames) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
    Pop-Location
}
