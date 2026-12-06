param(
    [ValidateSet('capacity','raw','mixed','ha','smoke','mysql','fairness','sku','rolling','promotion','merchant')][string]$Mode = 'capacity',
    [ValidateRange(5,120)][int]$Seconds = 45,
    [ValidateRange(1,1250)][int]$Rate = 500,
    [ValidateRange(256,4096)][int]$RawClientInFlight = 768,
    [ValidateRange(1,1250)][int[]]$RepeatRates,
    [ValidateRange(1,1250)][int[]]$RawRates,
    [ValidateRange(1,120)][int]$HeadroomWaitMinutes = 20,
    [string]$CancelFile,
    [switch]$LowMemory
)
$ErrorActionPreference = 'Stop'
if ($RepeatRates -and ($Mode -ne 'capacity' -or @($RepeatRates | Sort-Object -Unique).Count -ne $RepeatRates.Count)) {
    throw 'RepeatRates requires capacity mode and distinct arrival rates'
}
if ($RawRates -and ($Mode -ne 'raw' -or ($RawRates -join ',') -ne (($RawRates | Sort-Object -Unique) -join ','))) {
    throw 'RawRates requires raw mode and strictly increasing arrival rates'
}
if ($LowMemory -and $Mode -notin 'ha','fairness','rolling','mixed','sku','promotion','merchant') {
    throw 'LowMemory is available for lifecycle, failover and fairness drills'
}
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
. (Join-Path $PSScriptRoot 'heavy-host.ps1')
$runId = [guid]::NewGuid()
$hostDirectory = Join-Path $root ('target/scheme-a-ha-review/drills/' + $runId.ToString('N'))
$null = New-Item -ItemType Directory -Path $hostDirectory -Force
if ($CancelFile) { $CancelFile = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($CancelFile) }
else { $CancelFile = Join-Path $hostDirectory 'cancel' }
$hostSamples = [Collections.Generic.List[object]]::new()
$runtimeSamples = [Collections.Concurrent.ConcurrentQueue[object]]::new()
$sampler = $null
$samplerTask = $null
$stopSampler = [Threading.ManualResetEventSlim]::new()
$floor = [math]::Max(4.5,[double]$env:BENCH_FREE_GIB)
$stopAtFreeGiB = $floor + 0.75
$settings = @{
    BENCH_RUN_KEY = $runId.ToString('N')
    BENCH_FREE_GIB = $stopAtFreeGiB.ToString([Globalization.CultureInfo]::InvariantCulture)
    BENCH_COUPON_APP = if ($Mode -eq 'merchant') { '1' } else { '0' }
    BENCH_DIAGNOSTICS = '1'
    BENCH_HTTP_HA = if ($Mode -eq 'ha') { '1' } else { '0' }
    BENCH_RAW = if ($Mode -eq 'raw') { '1' } else { '0' }
    BENCH_CLIENT_INFLIGHT = if ($Mode -eq 'raw') { [string]$RawClientInFlight } else { '768' }
    GATEWAY_ADAPTIVE_ENABLED = if ($Mode -eq 'raw') { 'false' } else { 'true' }
    BENCH_ADMISSION_MAX_AGE = '750ms'
    BENCH_SMALL_MIXED = if ($LowMemory -or $Mode -in 'mixed','sku','merchant') { '1' } else { '0' }
    _JAVA_OPTIONS = '-Xms64m -Xmx224m -Xss512k -XX:MaxDirectMemorySize=96m -XX:ActiveProcessorCount=3'
}
if ($settings.BENCH_SMALL_MIXED -eq '1') {
    $settings._JAVA_OPTIONS = '-Xms48m -Xmx176m -Xss512k -XX:+UseSerialGC -XX:MaxDirectMemorySize=64m -XX:ActiveProcessorCount=2'
}
$reserveAtStart = if ($Mode -in 'ha','fairness','mixed','sku','rolling','promotion') { 3.5 } else { 2.6 }
if ($Mode -eq 'merchant') { $reserveAtStart = 4.5 }
if ($Mode -eq 'raw' -and $RawClientInFlight -gt 768) {
    $reserveAtStart += [math]::Ceiling(($RawClientInFlight - 768) / 512) * 0.25
}
function Measure-DrillHost([string]$Phase) {
    $point = Measure-HeavyHost $root $Phase
    $hostSamples.Add($point)
    return $point
}
function Wait-TrainingHeadroom([datetime]$Deadline = [datetime]::UtcNow.AddMinutes($HeadroomWaitMinutes)) {
    $stable = 0
    while ($stable -lt 3) {
        Assert-HeavyHostWait $Deadline $CancelFile 'Training headroom wait'
        $point = Measure-DrillHost 'preflight'
        if (-not (Test-DiskIdleGuard $point)) { throw 'Physical disk is saturated or disk telemetry is unavailable' }
        if (($point.diskGiB.Values | Measure-Object -Minimum).Minimum -lt 5) { throw 'Insufficient SSD headroom' }
        if ($point.ramGiB -ge $stopAtFreeGiB + $reserveAtStart) { $stable++ } else { $stable = 0 }
        if ($stable -lt 3) { Start-Sleep -Seconds 2 }
    }
}
function Start-DrillHostSampler {
    $script:sampler = [powershell]::Create()
    $null = $sampler.AddScript({
        param($Helper, $RepoRoot, $Samples, $Stop)
        $ErrorActionPreference = 'Stop'
        . $Helper
        do {
            $Samples.Enqueue((Measure-HeavyHost $RepoRoot 'runtime'))
            if ($Samples.Count -gt 2048) {
                $old = $null
                $null = $Samples.TryDequeue([ref]$old)
            }
        } until ($Stop.Wait(5000))
    }).AddArgument((Join-Path $PSScriptRoot 'heavy-host.ps1')).AddArgument($root).AddArgument($runtimeSamples).AddArgument($stopSampler)
    $script:samplerTask = $sampler.BeginInvoke()
}
function Save-DrillHost {
    $sampleErrors = @()
    $stopSampler.Set()
    if ($sampler) {
        try {
            if ($samplerTask) { $null = $sampler.EndInvoke($samplerTask) }
        } catch { $sampleErrors += $_.Exception.Message }
        finally { $sampler.Dispose() }
    }
    foreach ($point in $runtimeSamples) { $hostSamples.Add($point) }
    try { $null = Measure-DrillHost 'post-teardown' }
    catch { $sampleErrors += $_.Exception.Message }
    $sampleError = $sampleErrors -join ' | '
    $hostRecord = [ordered]@{ runId = $runId.ToString('N'); samples = @($hostSamples | Sort-Object { $_.utc }); sampleError = $sampleError }
    $hostRecord | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $hostDirectory 'host.json')
    if ($sampleError) { throw "Host telemetry failed: $sampleError" }
}
function Build-BenchApplications {
    $modules=@('mall-common','mall-gateway','mall-seckill-service','mall-order-service')
    if ($env:BENCH_COUPON_APP -eq '1') { $modules += 'mall-coupon-service' }
    $latest=@{}
    $parentPom=(Get-Item -LiteralPath (Join-Path $root 'pom.xml')).LastWriteTimeUtc
    foreach ($module in $modules) {
        $moduleRoot=Join-Path $root $module
        $ownPom=(Get-Item -LiteralPath (Join-Path $moduleRoot 'pom.xml')).LastWriteTimeUtc
        $source=Get-ChildItem -File -Recurse -LiteralPath (Join-Path $moduleRoot 'src/main') |
            Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1 -ExpandProperty LastWriteTimeUtc
        $inputs=@($parentPom,$ownPom,$source)
        if ($module -in 'mall-seckill-service','mall-order-service','mall-coupon-service') { $inputs += $latest['mall-common'] }
        $latest[$module]=($inputs | Sort-Object -Descending | Select-Object -First 1)
    }
    $stale=@($modules | Where-Object {
        $jar=Join-Path $root "$_/target/$_-1.0.0-SNAPSHOT.jar"
        !(Test-Path -LiteralPath $jar) -or (Get-Item -LiteralPath $jar).LastWriteTimeUtc -lt $latest[$_]
    })
    if ($stale.Count) {
        if ('mall-common' -in $stale) { $stale=@($stale + @($modules | Where-Object { $_ -notin 'mall-common','mall-gateway' }) | Select-Object -Unique) }
        Push-Location $root
        try {
            & mvn -B -pl ($stale -join ',') -am '-Dmaven.test.skip=true' '-Dmaven.jar.forceCreation=true' package
            if ($LASTEXITCODE -ne 0) { throw 'Cannot build the current benchmark applications' }
        } finally { Pop-Location }
        Wait-TrainingHeadroom
    }
}
function Get-DrillJavaVersion {
    $launcher=if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java.exe -ErrorAction SilentlyContinue).Source }
    if (!$launcher -or !(Test-Path -LiteralPath $launcher -PathType Leaf)) { return }
    $release=Join-Path (Split-Path (Split-Path $launcher -Parent) -Parent) 'release'
    if (Test-Path -LiteralPath $release -PathType Leaf) {
        $version=Select-String -LiteralPath $release -Pattern '^JAVA_VERSION="([^"]+)"$' | Select-Object -First 1
        if ($version) { $version.Matches[0].Groups[1].Value }
    }
}
$evidenceDirectory = Join-Path $PSScriptRoot 'runs'
$null = New-Item -ItemType Directory -Force -Path $evidenceDirectory
$outputFile = Join-Path $evidenceDirectory ("{0}-{1}.json" -f $Mode,$settings.BENCH_RUN_KEY)
$report = [ordered]@{ mode=$Mode; queued_utc=[datetime]::UtcNow.ToString('o'); started_utc=$null; java_home=$env:JAVA_HOME; java_version=Get-DrillJavaVersion
    host_evidence=(Join-Path $hostDirectory 'host.json'); cancel_file=$CancelFile
    floor_gib=$floor; stop_at_free_gib=$stopAtFreeGiB; adaptive=$settings.GATEWAY_ADAPTIVE_ENABLED; pending_age_limit=$settings.BENCH_ADMISSION_MAX_AGE
    receipt_backpressure_enforced=($Mode -ne 'raw'); client_max_inflight=[int]$settings.BENCH_CLIENT_INFLIGHT
    sentinel_max_concurrent=$(if ($Mode -eq 'raw') { $RawClientInFlight + 256 } else { 256 })
    small_mixed=$settings.BENCH_SMALL_MIXED; compose_memory_profile=$(if ($settings.BENCH_SMALL_MIXED -eq '1') { 'compact' } else { 'standard' })
    application_jvm_options=$settings._JAVA_OPTIONS
    artifacts=@{}; stages=@(); status='running'; cleanup=$false }
if ($Mode -eq 'merchant') {
    $report.start_at_free_gib = $stopAtFreeGiB + $reserveAtStart
    Write-Output "Merchant run $($settings.BENCH_RUN_KEY) queued. Start at $($report.start_at_free_gib) GiB available, stop at $stopAtFreeGiB GiB."
}
function Save-Report {
    [IO.File]::WriteAllText($outputFile, ($report | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
}
function Read-DrillJson([string]$Path) {
    Get-Content -Raw -Encoding utf8 -LiteralPath $Path | ConvertFrom-Json
}
function Invoke-Stage([int]$Requests,[int]$Duration,[string]$Label) {
    $errorLog=Join-Path $dir 'capacity-stderr.txt'
    $nodePath=(Get-Command node -CommandType Application | Select-Object -First 1).Source
    $arguments='"{0}" --rate={1} --seconds={2}' -f (Join-Path $PSScriptRoot 'capacity.cjs'),$Requests,$Duration
    $info=[Diagnostics.ProcessStartInfo]::new($nodePath,$arguments)
    $info.UseShellExecute=$false
    $info.CreateNoWindow=$true
    $info.RedirectStandardError=$true
    $info.RedirectStandardOutput=$true
    $stderr=[IO.File]::Create($errorLog)
    try {
        $process=[Diagnostics.Process]::Start($info)
        try {
            $outputCopy=$process.StandardOutput.BaseStream.CopyToAsync([IO.Stream]::Null)
            $errorCopy=$process.StandardError.BaseStream.CopyToAsync($stderr)
            $process.WaitForExit()
            [Threading.Tasks.Task]::WaitAll([Threading.Tasks.Task[]]@($outputCopy,$errorCopy))
            $code=$process.ExitCode
        } finally { $process.Dispose() }
    } finally { $stderr.Dispose() }
    if ($code -ne 0) {
        $report.failed_stage=[ordered]@{ label=$Label; exit_code=$code; diagnostics=[IO.File]::ReadAllLines($errorLog,[Text.Encoding]::UTF8) }
        if ($Mode -eq 'raw') { $report.ladder_stop='incomplete_stage' }
    }
    $file=Join-Path $dir "calibration-$Requests.json"
    if (!(Test-Path -LiteralPath $file)) { throw "Missing measurement for $Label (exit $code)" }
    $stage=(Read-DrillJson $file).stages[-1]
    if ($stage.rate -ne $Requests -or $stage.planned -ne $Requests * $Duration) { throw "Unexpected measurement for $Label" }
    $report.stages += [ordered]@{ label=$Label; result=$stage }
    Save-Report
    Remove-Item -LiteralPath $file
    Write-Output "$Label planned=$($stage.planned) accepted=$($stage.outcomes.accepted) visible_p99_ms=$($stage.visible_p99_ms) passed=$($stage.passes)"
    if ($code -ne 0) { throw "Stage $Label interrupted" }
}
function Invoke-Mixed([int]$Requests,[int]$Duration,[int]$Cancel,[int]$Settle,[string]$Label) {
    $before=@(Get-ChildItem -LiteralPath $dir -Filter 'mixed-*.json' | ForEach-Object Name)
    & node (Join-Path $PSScriptRoot 'mixed.cjs') "--rate=$Requests" "--seconds=$Duration" --pay=60 "--cancel=$Cancel" --poll-ms=500 "--settle-seconds=$Settle"
    $code=$LASTEXITCODE
    $new=@(Get-ChildItem -LiteralPath $dir -Filter 'mixed-*.json' | Where-Object { $_.Name -notin $before })
    if ($new.Count -ne 1) { throw "Missing unique report for $Label" }
    $report[$Label]=Read-DrillJson $new[0].FullName
    Save-Report
    if ($code -ne 0) { throw "$Label did not reconcile" }
}
$localRun=$null
$enteredRoot=$false
$dir=$null
$childVariables=@('BENCH_COMPOSE_OWNER','BENCH_COMPOSE_RUN','BENCH_DB_PASSWORD','BENCH_GRAFANA_PASSWORD','MYSQL_PWD',
    'DB_PASSWORD','JWT_SECRET','MALL_INTERNAL_KEY','MYSQL_PORT','REDIS_PORT','KAFKA_BOOTSTRAP','SERVER_ADDRESS',
    'MALL_SENTINEL_SECKILL_MAX_CONCURRENT','GATEWAY_ADAPTIVE_KAFKA_ENABLED','GATEWAY_ADAPTIVE_SECKILL_INITIAL','GATEWAY_ADAPTIVE_SECKILL_MAX')
if ($Mode -eq 'ha') { $childVariables+='MALL_ORDER_EXPORT_DIRECTORY' }
if ($Mode -in 'mysql','rolling') { $childVariables+='MAVEN_OPTS' }
if ($Mode -eq 'mysql') {
    $childVariables+=@('JAVA_HOME','MALL_SQL_BASELINE','MALL_BASELINE_PORT','MALL_BASELINE_DB_PASSWORD','MALL_BASELINE_JWT',
        'MALL_BASELINE_RATE','MALL_BASELINE_SECONDS','MALL_BASELINE_ROUNDS','MALL_BASELINE_DRIVER','MALL_BASELINE_SCRATCH','MALL_BASELINE_RESULT','MALL_BASELINE_SCHEMA')
}
$previousEnvironment=@{}
foreach ($name in @($settings.Keys) + $childVariables) { $previousEnvironment[$name]=[Environment]::GetEnvironmentVariable($name) }
try {
    foreach ($name in $settings.Keys) { [Environment]::SetEnvironmentVariable($name,$settings[$name]) }
    $dir = & (Join-Path $PSScriptRoot 'state-path.ps1')
    $deadline = [datetime]::UtcNow.AddMinutes($HeadroomWaitMinutes)
    Write-Output "Drill host evidence $hostDirectory"
    $localRun = Enter-HeavyHostLock $root $deadline $CancelFile
    Wait-TrainingHeadroom $deadline
    Start-DrillHostSampler
    Push-Location $root
    $enteredRoot=$true
    $report.started_utc=[datetime]::UtcNow.ToString('o')
    Build-BenchApplications
    $servicesToRecord = @('mall-gateway','mall-order-service','mall-seckill-service')
    if ($env:BENCH_COUPON_APP -eq '1') { $servicesToRecord += 'mall-coupon-service' }
    foreach ($module in $servicesToRecord) {
        $report.artifacts[$module]=(Get-FileHash -LiteralPath (Join-Path $root "$module/target/$module-1.0.0-SNAPSHOT.jar")).Hash
    }
    if ($Mode -eq 'rolling') {
        & (Join-Path $PSScriptRoot 'build-rolling-baseline.ps1')
        Wait-TrainingHeadroom
    }
    Wait-TrainingHeadroom
    & (Join-Path $PSScriptRoot 'environment.ps1') up -RunId $runId
    if ($Mode -notin 'mixed','sku','rolling','promotion','merchant') {
        $smokeLog=@(& node (Join-Path $PSScriptRoot 'capacity.cjs') --smoke)
        $smokeCode=$LASTEXITCODE
        $smokeFile=Join-Path $dir 'smoke.json'
        if (Test-Path -LiteralPath $smokeFile) {
            $report.smoke = (Read-DrillJson $smokeFile).stages[-1]
        }
        if ($smokeCode -ne 0) { throw "Smoke did not settle. $($smokeLog -join ' ')" }
    } else {
        $readyOutput=@(& node (Join-Path $PSScriptRoot 'capacity.cjs') --ready)
        if ($LASTEXITCODE -ne 0) { throw "Services for $Mode did not become ready. $($readyOutput -join ' ')" }
    }
    if ($Mode -in 'capacity','raw','ha','mysql') { Invoke-Stage 100 12 'warmup' }
    if ($RepeatRates) {
        $report.repeated_rates = @($RepeatRates)
        $report.three_round_slo = @()
        for ($round=0; $round -lt 3; $round++) {
            for ($position=0; $position -lt $RepeatRates.Count; $position++) {
                $load=$RepeatRates[($position + $round) % $RepeatRates.Count]
                Invoke-Stage $load $Seconds "slo-$load-round-$($round + 1)"
                if ($report.stages[-1].result.memory_stopped) { throw 'Training memory reserve reached' }
            }
        }
        foreach ($load in $RepeatRates) {
            $trials=@($report.stages | Where-Object { $_.label -like "slo-$load-round-*" })
            $passes=@($trials | Where-Object { $_.result.passes }).Count
            $report.three_round_slo += [ordered]@{ rate=$load; rounds=$trials.Count; passed_rounds=$passes; passed=($passes -eq 3) }
        }
    } elseif ($Mode -in 'capacity','raw') {
        if ($Mode -eq 'capacity') {
            for ($round=1; $round -le 3; $round++) { Invoke-Stage $Rate $Seconds "repeat-$round" }
        }
        $misses=0
        $plateau=0
        $previousWindow=$null
        $report.ladder_stop='configured_ceiling'
        $ladder=if ($RawRates) { $RawRates } else { 50,100,200,300,400,500,750,900,1100,1250 }
        $report.ladder_rates=@($ladder)
        foreach ($load in $ladder) {
            Invoke-Stage $load $Seconds "ladder-$load"
            $sample=$report.stages[-1].result
            if ($sample.memory_stopped) { $report.ladder_stop='memory_floor'; break }
            if ($Mode -eq 'capacity') {
                if ($sample.passes) { $misses=0 } else { $misses++ }
                if ($misses -ge 2) { $report.ladder_stop='two_failed_slo_stages'; break }
            } else {
                if (!$sample.accounting_passed -or !$sample.receipt_audit.complete -or !$sample.receipt_audit.passed -or
                        $sample.receipt_audit.matched -le 0 -or $sample.receipt_audit.matched -ne $sample.outcomes.accepted) {
                    $report.ladder_stop='unverified_accounting'
                    throw "Raw stage at $load QPS lacks reconciled orders"
                }
                $httpFailures=@($sample.outcomes.PSObject.Properties | Where-Object { $_.Name -like 'http_*' -and $_.Value -gt 0 })
                $classified=@($sample.buy_response_classes.PSObject.Properties | Where-Object { $_.Value -gt 0 })
                $classifiedCount=($classified | Measure-Object -Property Value -Sum).Sum
                if ($null -eq $classifiedCount -or $classifiedCount -ne $sample.launched) {
                    $report.ladder_stop='unclassified_requests'
                    throw "Missing purchase outcome classifications at $load QPS"
                }
                $activeRefusalClasses=@('gateway_backlog_rejected','gateway_concurrency_rejected','gateway_token_rejected',
                    'http_429_rejected','service_rate_rejected','service_busy_rejected')
                $rejections=@($classified | Where-Object Name -in $activeRefusalClasses)
                if ($sample.gateway_rejections.concurrency -ne 0 -or $sample.gateway_rejections.backlog -ne 0 -or
                        $sample.receipt_backlog_rejections -ne 0 -or $rejections.Count -gt 0) {
                    $report.ladder_stop='admission_controls_not_verified'
                    throw "Admission guards rejected traffic or were unobserved during raw stage at $load QPS"
                }
                if ($httpFailures.Count -gt 0) {
                    if ($sample.buy_response_classes.unknown_gateway_fallback -gt 0 -or $sample.buy_response_classes.unknown_http_503 -gt 0) {
                        $report.ladder_stop='unconfirmed_http_responses'
                        throw "Raw stage at $load QPS includes HTTP 503 responses with unconfirmed purchase outcomes"
                    }
                    $report.ladder_stop='unexpected_buy_response'
                    throw "Unexpected raw purchase outcomes at $load QPS: $($httpFailures.Name -join ', ')"
                }
                $window=$sample.committed_window
                if (!$window.within_cutoff_tolerance -or $null -eq $window.rate_lower_rps -or $null -eq $window.rate_upper_rps -or
                        $window.rate_lower_rps -lt 0 -or $window.rate_lower_rps -gt $window.rate_upper_rps) {
                    $report.ladder_stop='missing_window_measurement'
                    throw "No measured throughput interval at $load QPS"
                }
                if (!$sample.measurement_complete) {
                    $report.ladder_stop='incomplete_stage'
                    throw "Incomplete measurement at $load QPS"
                }
                if ($sample.buy_response_classes.client_unsent_port_exhausted -gt 0) { $report.ladder_stop='client_socket_exhaustion'; break }
                $unsent=@($classified | Where-Object Name -like 'client_unsent_*')
                if ($unsent.Count) {
                    $report.client_unsent_classes=@($unsent.Name)
                    $report.ladder_stop='client_requests_not_sent'
                    break
                }
                if ($sample.outcomes.client_skipped -gt 0) { $report.ladder_stop='client_inflight_ceiling'; break }
                if ($null -ne $previousWindow -and $window.rate_upper_rps -le 1.05 * $previousWindow.rate_lower_rps -and
                        $window.rate_upper_rps -lt 0.95 * $load) {
                    $plateau++
                } else { $plateau=0 }
                $previousWindow=$window
                if ($plateau -ge 2) { $report.ladder_stop='two_stages_without_commit_growth'; break }
            }
        }
    } elseif ($Mode -eq 'ha') {
        & node (Join-Path $PSScriptRoot 'capacity.cjs') --ha-load "--rate=$Rate"
        $code=$LASTEXITCODE
        $file=Get-ChildItem -LiteralPath $dir -Filter 'ha-load-*.json' | Select-Object -First 1
        if ($file) { $report.failover=Read-DrillJson $file.FullName }
        if ($code -ne 0) { throw 'HA verification failed' }
    } elseif ($Mode -eq 'mysql') {
        Invoke-Stage $Rate $Seconds 'system-before-sql-baseline'
        & (Join-Path $PSScriptRoot 'mysql-only.ps1') -Rate $Rate -Seconds $Seconds -Rounds 2 -JdkHome $env:JAVA_HOME -ReserveGiB $stopAtFreeGiB -Result (Join-Path $dir 'mysql-only.json')
        $report.mysql=Read-DrillJson (Join-Path $dir 'mysql-only.json')
        Invoke-Stage $Rate $Seconds 'system-after-sql-baseline'
    } elseif ($Mode -eq 'fairness') {
        $free=[double](node -p "require('node:os').freemem()/1024**3")
        if ($LASTEXITCODE -ne 0 -or $free -lt $stopAtFreeGiB + 1.3) { throw 'Insufficient training headroom for the second gateway JVM' }
        & (Join-Path $PSScriptRoot 'start-apps.ps1') gateway-peer
        & node (Join-Path $PSScriptRoot 'gateway-fairness.cjs')
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'gateway-fairness.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Fairness evidence was not recorded (exit $code)" }
        $report.fairness=Read-DrillJson $file
        if ($code -ne 0 -or $report.fairness.status -ne 'observed' -or
                $report.fairness.receipt_and_inventory_verified -ne $true -or
                $report.fairness.fairness_evidence_complete -ne $true) {
            throw "Fairness verification failed (exit $code): $($report.fairness.failure)"
        }
    } elseif ($Mode -eq 'promotion') {
        & node (Join-Path $PSScriptRoot 'durable-redis-promotion.cjs') --ephemeral | Out-Null
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'promotion-result.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw 'Redis promotion evidence was not recorded' }
        $report.promotion=Read-DrillJson $file
        if ($code -ne 0 -or $report.promotion.passed -ne $true) { throw "Redis promotion failed: $($report.promotion.failure)" }
    } elseif ($Mode -eq 'rolling') {
        & node (Join-Path $PSScriptRoot 'rolling.cjs')
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'rolling-result.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw 'Rolling evidence was not recorded' }
        $report.rolling=Read-DrillJson $file
        if ($code -ne 0 -or $report.rolling.passed -ne $true -or
            !$report.rolling.legacy_producer.order -or
            $report.rolling.migrated_legacy_cancellation.order -cne $report.rolling.legacy_producer.order) {
            throw "Rolling upgrade or original-order cancellation did not reconcile: $($report.rolling.failure)"
        }
    } elseif ($Mode -eq 'merchant') {
        & node (Join-Path $PSScriptRoot 'merchant-coupons.cjs')
        $code=$LASTEXITCODE
        $file=Join-Path $dir 'merchant-result.json'
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw 'Merchant evidence was not recorded' }
        $report.merchant=Read-DrillJson $file
        if ($code -ne 0 -or $report.merchant.passed -ne $true) { throw "Merchant verification failed: $($report.merchant.failure)" }
        Save-Report
        & node (Join-Path $PSScriptRoot '../experiments/verify-gateway.cjs')
        $experimentCode=$LASTEXITCODE
        $experimentFile=Join-Path $dir 'experiment-result.json'
        if (!(Test-Path -LiteralPath $experimentFile -PathType Leaf)) { throw 'Coupon experiment evidence was not recorded' }
        $report.experiment=Read-DrillJson $experimentFile
        if ($experimentCode -ne 0 -or $report.experiment.passed -ne $true -or $report.experiment.report.mature -ne $false) {
            throw "Coupon experiment gateway verification failed: $($report.experiment.failure)"
        }
    } elseif ($Mode -eq 'sku') {
        & node (Join-Path $PSScriptRoot 'sku-sales.cjs') | Out-Null
        $code=$LASTEXITCODE
        $files=@(Get-ChildItem -File -LiteralPath $dir -Filter 'sku-sales-*.json')
        if ($files.Count -ne 1) { throw 'Expected one SKU reconciliation report in the isolated run directory' }
        $report.sku=Read-DrillJson $files[0].FullName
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
    if ($dir -and (Test-Path -LiteralPath $dir)) {
        $logNames=@('order','gateway','seckill')
        if ($Mode -eq 'merchant') { $logNames += 'coupon' }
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
        if ($localRun -and (Test-Path -LiteralPath (Join-Path $dir 'local.env'))) {
            & (Join-Path $PSScriptRoot 'environment.ps1') down -RunId $runId
        }
        if ($localRun -and (Test-Path -LiteralPath $dir)) {
            $actual=(Resolve-Path -LiteralPath $dir).Path
            $base=(Resolve-Path -LiteralPath (Join-Path $root 'target/chain-benchmark')).Path
            if ((Split-Path $actual -Parent) -ne $base -or (Split-Path $actual -Leaf) -cne $runId.ToString('N')) { throw 'Unexpected drill directory' }
            Remove-Item -LiteralPath $actual -Recurse -Force
        }
        $report.cleanup=$true
    } finally {
        foreach ($name in $previousEnvironment.Keys) {
            if ($null -eq $previousEnvironment[$name]) {
                Remove-Item -LiteralPath ('Env:'+$name) -ErrorAction SilentlyContinue
            } else {
                [Environment]::SetEnvironmentVariable($name,$previousEnvironment[$name])
            }
        }
        $report.finished_utc=[datetime]::UtcNow.ToString('o')
        try {
            try { Save-DrillHost }
            catch {
                $report.host_error = $_.Exception.Message
                throw
            } finally { Save-Report }
        } finally {
            $stopSampler.Dispose()
            if ($localRun) { $localRun.Dispose() }
            if ($enteredRoot) { Pop-Location }
        }
        Write-Output "Report $outputFile"
    }
}
