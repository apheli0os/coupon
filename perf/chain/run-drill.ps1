param(
    [ValidateSet('capacity','raw','mixed','ha','smoke','mysql','fairness','sku','rolling')][string]$Mode = 'capacity',
    [ValidateRange(5,120)][int]$Seconds = 45,
    [ValidateRange(1,1250)][int]$Rate = 500,
    [ValidateRange(256,4096)][int]$RawClientInFlight = 768
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$runId = [guid]::NewGuid()
$env:BENCH_RUN_KEY = $runId.ToString('N')
$dir = & (Join-Path $PSScriptRoot 'state-path.ps1')
$floor = [math]::Max(4.5,[double]$env:BENCH_FREE_GIB)
$env:BENCH_FREE_GIB = [string]$floor
$env:BENCH_DIAGNOSTICS = '1'
$env:BENCH_HTTP_HA = if ($Mode -eq 'ha') { '1' } else { '0' }
$env:BENCH_RAW = if ($Mode -eq 'raw') { '1' } else { '0' }
$env:BENCH_CLIENT_INFLIGHT = if ($Mode -eq 'raw') { [string]$RawClientInFlight } else { '768' }
$env:GATEWAY_ADAPTIVE_ENABLED = if ($Mode -eq 'raw') { 'false' } else { 'true' }
$env:BENCH_ADMISSION_MAX_AGE = '750ms'
$env:_JAVA_OPTIONS = '-Xms64m -Xmx224m -Xss512k -XX:MaxDirectMemorySize=96m -XX:ActiveProcessorCount=3'
$env:BENCH_SMALL_MIXED=if ($Mode -in 'mixed','sku') { '1' } else { '0' }
if ($env:BENCH_SMALL_MIXED -eq '1') {
    $env:_JAVA_OPTIONS = '-Xms48m -Xmx176m -Xss512k -XX:+UseSerialGC -XX:MaxDirectMemorySize=64m -XX:ActiveProcessorCount=2'
}
$reserveAtStart = if ($Mode -in 'ha','fairness','mixed','sku','rolling') { 3.5 } else { 2.6 }
if ($Mode -eq 'raw' -and $RawClientInFlight -gt 768) {
    $reserveAtStart += [math]::Ceiling(($RawClientInFlight - 768) / 512) * 0.25
}
function Wait-TrainingHeadroom {
    $stable = 0
    while ($stable -lt 3) {
        $free = [double](node -p "require('node:os').freemem()/1024**3")
        if ($LASTEXITCODE -ne 0) { throw 'Cannot sample available host memory' }
        if ($free -ge $floor + $reserveAtStart) { $stable++ } else { $stable = 0 }
        if ($stable -lt 3) { Start-Sleep -Seconds 2 }
    }
}
Wait-TrainingHeadroom
$modules=@('mall-common','mall-gateway','mall-seckill-service','mall-order-service')
$latest=@{}
$parentPom=(Get-Item -LiteralPath (Join-Path $root 'pom.xml')).LastWriteTimeUtc
foreach ($module in $modules) {
    $moduleRoot=Join-Path $root $module
    $ownPom=(Get-Item -LiteralPath (Join-Path $moduleRoot 'pom.xml')).LastWriteTimeUtc
    $source=Get-ChildItem -File -Recurse -LiteralPath (Join-Path $moduleRoot 'src/main') |
        Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1 -ExpandProperty LastWriteTimeUtc
    $inputs=@($parentPom,$ownPom,$source)
    if ($module -in 'mall-seckill-service','mall-order-service') { $inputs += $latest['mall-common'] }
    $latest[$module]=($inputs | Sort-Object -Descending | Select-Object -First 1)
}
$stale=@($modules | Where-Object {
    $jar=Join-Path $root "$_/target/$_-1.0.0-SNAPSHOT.jar"
    !(Test-Path -LiteralPath $jar) -or (Get-Item -LiteralPath $jar).LastWriteTimeUtc -lt $latest[$_]
})
if ($stale.Count) {
    if ('mall-common' -in $stale) { $stale=@($stale + 'mall-seckill-service','mall-order-service' | Select-Object -Unique) }
    Push-Location $root
    try {
        & mvn -B -pl ($stale -join ',') -am '-Dmaven.test.skip=true' '-Dmaven.jar.forceCreation=true' package
        if ($LASTEXITCODE -ne 0) { throw 'Cannot build the current benchmark applications' }
    } finally { Pop-Location }
    Wait-TrainingHeadroom
}
$evidenceDirectory = Join-Path $PSScriptRoot 'runs'
$null = New-Item -ItemType Directory -Force -Path $evidenceDirectory
$outputFile = Join-Path $evidenceDirectory ("{0}-{1}.json" -f $Mode,$env:BENCH_RUN_KEY)
$hashes = @{}
foreach ($module in 'mall-gateway','mall-order-service','mall-seckill-service') {
    $hashes[$module]=(Get-FileHash -LiteralPath (Join-Path $root "$module/target/$module-1.0.0-SNAPSHOT.jar")).Hash
}
$report = [ordered]@{ mode=$Mode; started_utc=[datetime]::UtcNow.ToString('o'); java_home=$env:JAVA_HOME
    floor_gib=$floor; adaptive=$env:GATEWAY_ADAPTIVE_ENABLED; pending_age_limit=$env:BENCH_ADMISSION_MAX_AGE
    receipt_backpressure_enforced=($Mode -ne 'raw'); client_max_inflight=[int]$env:BENCH_CLIENT_INFLIGHT
    sentinel_max_concurrent=$(if ($Mode -eq 'raw') { $RawClientInFlight + 256 } else { 256 })
    small_mixed=$env:BENCH_SMALL_MIXED; application_jvm_options=$env:_JAVA_OPTIONS
    artifacts=$hashes; stages=@(); status='running'; cleanup=$false }
function Save-Report {
    [IO.File]::WriteAllText($outputFile, ($report | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
}
function Invoke-Stage([int]$Requests,[int]$Duration,[string]$Label) {
    & node (Join-Path $PSScriptRoot 'capacity.cjs') "--rate=$Requests" "--seconds=$Duration" | Out-Null
    $code=$LASTEXITCODE
    $file=Join-Path $dir "calibration-$Requests.json"
    if (!(Test-Path -LiteralPath $file)) { throw "Missing measurement for $Label (exit $code)" }
    if (Test-Path -LiteralPath $file) {
        $stage=(Get-Content -Raw -LiteralPath $file | ConvertFrom-Json).stages[-1]
        if ($stage.rate -ne $Requests -or $stage.planned -ne $Requests * $Duration) { throw "Unexpected measurement for $Label" }
        $report.stages += [ordered]@{ label=$Label; result=$stage }
        Remove-Item -LiteralPath $file
        Save-Report
        Write-Output "$Label planned=$($stage.planned) accepted=$($stage.outcomes.accepted) visible_p99_ms=$($stage.visible_p99_ms) passed=$($stage.passes)"
    }
    if ($code -ne 0) { throw "Stage $Label interrupted" }
}
function Invoke-Mixed([int]$Requests,[int]$Duration,[int]$Cancel,[int]$Settle,[string]$Label) {
    $before=@(Get-ChildItem -LiteralPath $dir -Filter 'mixed-*.json' | ForEach-Object Name)
    & node (Join-Path $PSScriptRoot 'mixed.cjs') "--rate=$Requests" "--seconds=$Duration" --pay=60 "--cancel=$Cancel" --poll-ms=500 "--settle-seconds=$Settle"
    $code=$LASTEXITCODE
    $new=@(Get-ChildItem -LiteralPath $dir -Filter 'mixed-*.json' | Where-Object { $_.Name -notin $before })
    if ($new.Count -ne 1) { throw "Missing unique report for $Label" }
    $report[$Label]=Get-Content -Raw -LiteralPath $new[0].FullName | ConvertFrom-Json
    Save-Report
    if ($code -ne 0) { throw "$Label did not reconcile" }
}
Push-Location $root
try {
    if ($Mode -eq 'rolling') {
        & (Join-Path $PSScriptRoot 'build-rolling-baseline.ps1')
        Wait-TrainingHeadroom
    }
    & (Join-Path $PSScriptRoot 'environment.ps1') up -RunId $runId
    if ($Mode -notin 'mixed','sku','rolling') {
        $smokeLog=@(& node (Join-Path $PSScriptRoot 'capacity.cjs') --smoke)
        $smokeCode=$LASTEXITCODE
        $smokeFile=Join-Path $dir 'smoke.json'
        if (Test-Path -LiteralPath $smokeFile) {
            $report.smoke = (Get-Content -Raw -LiteralPath $smokeFile | ConvertFrom-Json).stages[-1]
        }
        if ($smokeCode -ne 0) { throw "Smoke did not settle. $($smokeLog -join ' ')" }
    } else {
        $readyOutput=@(& node (Join-Path $PSScriptRoot 'capacity.cjs') --ready)
        if ($LASTEXITCODE -ne 0) { throw "Services for $Mode did not become ready. $($readyOutput -join ' ')" }
    }
    if ($Mode -in 'capacity','raw','ha','mysql') { Invoke-Stage 100 12 'warmup' }
    if ($Mode -in 'capacity','raw') {
        if ($Mode -eq 'capacity') {
            for ($round=1; $round -le 3; $round++) { Invoke-Stage $Rate $Seconds "repeat-$round" }
        }
        $misses=0
        $plateau=0
        $previousThroughput=$null
        $report.ladder_stop='configured_ceiling'
        foreach ($load in 50,100,200,300,400,500,750,900,1100,1250) {
            Invoke-Stage $load $Seconds "ladder-$load"
            $sample=$report.stages[-1].result
            if ($sample.memory_stopped) { $report.ladder_stop='memory_floor'; break }
            if ($Mode -eq 'capacity') {
                if ($sample.passes) { $misses=0 } else { $misses++ }
                if ($misses -ge 2) { $report.ladder_stop='two_failed_slo_stages'; break }
            } else {
                if ($sample.outcomes.client_skipped -gt 0) { $report.ladder_stop='client_inflight_ceiling'; break }
                if (!$sample.accounting_passed -or $sample.receipt_audit.matched -le 0) {
                    $report.ladder_stop='unverified_accounting'
                    throw "Raw stage at $load QPS lacks reconciled orders"
                }
                if ($sample.gateway_rejections.concurrency -ne 0 -or $sample.gateway_rejections.backlog -ne 0 -or
                        $sample.receipt_backlog_rejections -ne 0) {
                    $report.ladder_stop='admission_controls_not_verified'
                    throw "Admission guards rejected traffic or were unobserved during raw stage at $load QPS"
                }
                $throughput=[double]$sample.committed_window_rps
                if ($null -ne $previousThroughput -and $throughput -le 1.05 * $previousThroughput -and $throughput -lt 0.95 * $load) {
                    $plateau++
                } else { $plateau=0 }
                $previousThroughput=$throughput
                if ($plateau -ge 2) { $report.ladder_stop='two_stages_without_commit_growth'; break }
            }
        }
    } elseif ($Mode -eq 'ha') {
        & node (Join-Path $PSScriptRoot 'capacity.cjs') --ha-load "--rate=$Rate"
        $code=$LASTEXITCODE
        $file=Get-ChildItem -LiteralPath $dir -Filter 'ha-load-*.json' | Select-Object -First 1
        if ($file) { $report.failover=Get-Content -Raw -LiteralPath $file.FullName | ConvertFrom-Json }
        if ($code -ne 0) { throw 'HA verification failed' }
    } elseif ($Mode -eq 'mysql') {
        Invoke-Stage $Rate $Seconds 'system-before-sql-baseline'
        & (Join-Path $PSScriptRoot 'mysql-only.ps1') -Rate $Rate -Seconds $Seconds -Rounds 2 -JdkHome $env:JAVA_HOME -ReserveGiB $floor -Result (Join-Path $dir 'mysql-only.json')
        $report.mysql=Get-Content -Raw -LiteralPath (Join-Path $dir 'mysql-only.json') | ConvertFrom-Json
        Invoke-Stage $Rate $Seconds 'system-after-sql-baseline'
    } elseif ($Mode -eq 'fairness') {
        & (Join-Path $PSScriptRoot 'start-apps.ps1') gateway-peer
        & node (Join-Path $PSScriptRoot 'gateway-fairness.cjs')
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'gateway-fairness.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Fairness evidence was not recorded (exit $code)" }
        $report.fairness=Get-Content -Raw -LiteralPath $file | ConvertFrom-Json
        if ($code -ne 0 -or $report.fairness.receipt_and_inventory_verified -ne $true) {
            throw "Fairness verification failed (exit $code): $($report.fairness.failure)"
        }
    } elseif ($Mode -eq 'rolling') {
        & node (Join-Path $PSScriptRoot 'rolling.cjs')
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'rolling-result.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw 'Rolling evidence was not recorded' }
        $report.rolling=Get-Content -Raw -LiteralPath $file | ConvertFrom-Json
        if ($code -ne 0 -or $report.rolling.passed -ne $true -or
            !$report.rolling.legacy_producer.order -or
            $report.rolling.migrated_legacy_cancellation.order -cne $report.rolling.legacy_producer.order) {
            throw "Rolling upgrade or original-order cancellation did not reconcile: $($report.rolling.failure)"
        }
    } elseif ($Mode -eq 'sku') {
        & node (Join-Path $PSScriptRoot 'sku-sales.cjs') | Out-Null
        $code=$LASTEXITCODE
        $files=@(Get-ChildItem -File -LiteralPath $dir -Filter 'sku-sales-*.json')
        if ($files.Count -ne 1) { throw 'Expected one SKU reconciliation report in the isolated run directory' }
        $report.sku=Get-Content -Raw -LiteralPath $files[0].FullName | ConvertFrom-Json
        if ($code -ne 0 -or !$report.sku.passed) { throw "SKU reconciliation failed: $($report.sku.failure)" }
    } elseif ($Mode -eq 'mixed') {
        Invoke-Mixed 5 6 40 65 'mixed_preflight'
        if ($report.mixed_preflight.accepted -ne $report.mixed_preflight.planned) { throw 'Mixed warmup did not accept every user' }
        Invoke-Mixed $Rate 960 20 990 'mixed'
    }
    $report.status='observed'
} catch {
    $report.status='interrupted'
    $report.error=$_.Exception.Message
    if (Test-Path -LiteralPath $dir) {
        $logNames=@('order','gateway','seckill')
        if ($Mode -eq 'fairness') { $logNames += 'gateway-peer' }
        foreach ($name in $logNames) {
            $log=Join-Path $dir "$name.log"
            if (Test-Path -LiteralPath $log) {
                $report["first_errors_$name"]=@(Select-String -LiteralPath $log -Pattern ' ERROR |Caused by:|Admission projection unavailable' |
                    Select-Object -First 12 | ForEach-Object { $_.Line })
                $report["diagnostics_$name"]=@(Get-Content -Tail 350 -LiteralPath $log |
                    Select-String 'ERROR|Exception|Caused by|Started .*Application' | Select-Object -Last 12 | ForEach-Object { $_.Line })
            }
        }
    }
    throw
} finally {
    try {
        if (Test-Path -LiteralPath (Join-Path $dir 'local.env')) {
            & (Join-Path $PSScriptRoot 'environment.ps1') down -RunId $runId
        }
        if (Test-Path -LiteralPath $dir) {
            $actual=(Resolve-Path -LiteralPath $dir).Path
            $base=(Resolve-Path -LiteralPath (Join-Path $root 'target/chain-benchmark')).Path
            if ((Split-Path $actual -Parent) -ne $base -or (Split-Path $actual -Leaf) -cne $runId.ToString('N')) { throw 'Unexpected drill directory' }
            Remove-Item -LiteralPath $actual -Recurse -Force
        }
        $report.cleanup=$true
    } finally {
        $report.finished_utc=[datetime]::UtcNow.ToString('o')
        Save-Report
        Pop-Location
        Write-Output "Report $outputFile"
    }
}
