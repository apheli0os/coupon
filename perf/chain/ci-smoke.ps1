$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
if (!$IsLinux) { throw 'The CI seckill smoke requires a Linux runner' }

$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$outputDirectory = Join-Path $root 'target/ci-seckill-smoke'
[void][IO.Directory]::CreateDirectory($outputDirectory)
$output = Join-Path $outputDirectory 'smoke.json'
$runId = [guid]::NewGuid()
$env:BENCH_RUN_KEY = $runId.ToString('N')
$env:BENCH_FREE_GIB = '5.25'
$env:BENCH_SMALL_MIXED = '0'
$env:BENCH_DIAGNOSTICS = '1'
$env:BENCH_RAW = '0'
$env:BENCH_MYSQL_IN_COMPOSE = '1'
$env:BENCH_ADMISSION_MAX_AGE = '750ms'
$env:SECKILL_ADMISSION_MODE = 'sql-durable'
$env:GATEWAY_ADAPTIVE_ENABLED = 'true'
$env:KAFKA_CONCURRENCY = '8'
$env:_JAVA_OPTIONS = '-Xms64m -Xmx224m -Xss512k -XX:MaxDirectMemorySize=96m -XX:ActiveProcessorCount=3'
$state = & (Join-Path $PSScriptRoot 'state-path.ps1')
$environment = Join-Path $PSScriptRoot 'environment.ps1'
. (Join-Path $PSScriptRoot 'ci-smoke-diagnostics.ps1')
. (Join-Path $PSScriptRoot 'chain-ports.ps1')
$previousPortPrefix = $env:BENCH_CI_PORT_PREFIX
$report = [ordered]@{
    run_id = $env:BENCH_RUN_KEY
    started_utc = [DateTime]::UtcNow.ToString('o')
    phase = 'runner_preflight'
    passed = $false
    cleanup = 'not_started'
    jar_sha256 = [ordered]@{}
    runtime = [ordered]@{
        compose_memory_profile = 'standard'
        application_jvm_options = $env:_JAVA_OPTIONS
        minimum_free_gib = [double]$env:BENCH_FREE_GIB
    }
    readiness = [ordered]@{
        mysql_schema_ready = $false
        redis_ping = $false
        launched_applications = @()
    }
}
$ownsState = $false
$failed = $false

function Save-Report {
    $json = $report | ConvertTo-Json -Depth 6
    $temporary = Join-Path $outputDirectory ($env:BENCH_RUN_KEY + '.json')
    [IO.File]::WriteAllText($temporary, $json + [Environment]::NewLine)
    [IO.File]::Move($temporary, $output, $true)
}

function Get-SmokeStageEvidence($Stage) {
    $purchaseCounts = [ordered]@{}
    $purchaseClasses = 'accepted','unknown_invalid_receipt','service_rate_rejected','service_busy_rejected','business_rejected',
        'unknown_business_response','unknown_gateway_fallback','gateway_backlog_rejected','unknown_http_503',
        'gateway_concurrency_rejected','gateway_token_rejected','http_429_rejected','unknown_http_429','unknown_http_response',
        'client_unsent_port_exhausted','client_unsent_before_connect','unknown_transport_response_started',
        'unknown_transport_flushed','unknown_transport_connected','unknown_transport_unobserved'
    foreach ($category in $purchaseClasses) {
        $count = $Stage.buy_response_classes.$category
        if ($null -ne $count) { $purchaseCounts[$category] = $count }
    }
    $evidence = [ordered]@{
        activity_id = $Stage.activity_id
        stage = $Stage.step
        planned = $Stage.planned
        scheduled = $Stage.scheduled
        launched = $Stage.launched
        accepted = $Stage.accepted
        purchase_outcomes = $purchaseCounts
        gateway_concurrency_rejections = $Stage.gateway_rejections.concurrency
        gateway_backlog_rejections = $Stage.gateway_rejections.backlog
        receipt_backlog_rejections = $Stage.receipt_backlog_rejections
        maximum_sampled_kafka_lag = $Stage.max_lag
        audited_receipts = $Stage.receipt_audit.matched
        visibility_samples = $Stage.visible_sample
        visible_orders = if ($null -ne $Stage.visible_sample) { $Stage.visible_sample - $Stage.visible_missing } else { $null }
        missing_orders = $Stage.visible_missing
        reconciled_orders = $Stage.settled.rows
        persisted_receipts = $Stage.settled.receipts
        initial_stock = $Stage.initial_stock
        remaining_sql_stock = $Stage.settled.remaining
        remaining_redis_stock = $Stage.stock_left
        accounting_passed = $Stage.accounting_passed
        measurement_complete = $Stage.measurement_complete
        measurement_error_fields = @($Stage.measurement_errors.PSObject.Properties.Name | Where-Object { $_ })
    }
    if ($null -ne $Stage.committed_window) {
        $evidence.commit_cutoff = [ordered]@{}
        foreach ($field in 'sent_after_start_ms','returned_after_start_ms','target_ms','allowed_lateness_ms') {
            $value = $Stage.committed_window.$field
            if (($value -is [int] -or $value -is [long] -or $value -is [double]) -and [double]::IsFinite([double]$value)) {
                $evidence.commit_cutoff[$field] = $value
            }
        }
        if ($Stage.committed_window.within_cutoff_tolerance -is [bool]) {
            $evidence.commit_cutoff.within_cutoff_tolerance = $Stage.committed_window.within_cutoff_tolerance
        }
    }
    if ($Stage.baseline) {
        $evidence.baseline = [ordered]@{
            probe = $Stage.baseline.probe
            failure = $Stage.baseline.failure
            timing_samples = $Stage.baseline.timing_samples
            kafka_fetch_clients = $Stage.baseline.kafka_fetch_clients
            mysql_errno = $Stage.baseline.mysql_errno
            http_status = $Stage.baseline.http_status
        }
    }
    return $evidence
}

function Test-SmokeStageEvidence($Evidence, [int]$Expected) {
    if ($Evidence.accounting_passed -isnot [bool] -or !$Evidence.accounting_passed -or
        $Evidence.measurement_complete -isnot [bool] -or !$Evidence.measurement_complete) { return $false }

    $counts = 'planned','scheduled','launched','accepted','audited_receipts','visibility_samples',
        'visible_orders','reconciled_orders','persisted_receipts'
    foreach ($field in $counts + @('missing_orders','initial_stock','remaining_sql_stock','remaining_redis_stock')) {
        $value = $Evidence[$field]
        if (($value -isnot [int] -and $value -isnot [long]) -or $value -lt 0) { return $false }
    }
    foreach ($field in $counts) {
        if ($Evidence[$field] -ne $Expected) { return $false }
    }
    return $Evidence.missing_orders -eq 0 -and $Evidence.remaining_sql_stock -eq $Evidence.remaining_redis_stock -and
        ($Evidence.initial_stock - $Expected) -eq $Evidence.remaining_sql_stock
}

try {
    Save-Report
    foreach ($command in 'docker','node','df','chmod') {
        if (!(Get-Command $command -CommandType Application -ErrorAction SilentlyContinue)) {
            $report.missing_executable = $command
            throw 'Required runner executable unavailable'
        }
    }
    if (!$env:JAVA_HOME -or !(Test-Path -LiteralPath (Join-Path $env:JAVA_HOME 'bin/java') -PathType Leaf)) {
        $report.missing_executable = 'JAVA_HOME/bin/java'
        throw 'Java executable unavailable in JAVA_HOME'
    }
    & docker compose version --short *> $null
    if ($LASTEXITCODE -ne 0) {
        $report.missing_executable = 'docker compose'
        throw 'Docker Compose unavailable'
    }
    $memory = Select-String -LiteralPath /proc/meminfo -Pattern '^MemAvailable:\s+(\d+) kB$'
    if (!$memory) { throw 'Cannot determine runner memory' }
    $report.available_memory_gib = [Math]::Round([double]$memory.Matches[0].Groups[1].Value / 1MB, 2)
    if ([double]$memory.Matches[0].Groups[1].Value -lt (($report.runtime.minimum_free_gib + 2.6) * 1MB)) {
        throw 'Insufficient runner memory for the smoke'
    }
    $disk = & df -k --output=avail -- $root
    if ($LASTEXITCODE -ne 0 -or $disk[-1] -notmatch '^\s*\d+\s*$') { throw 'Cannot determine runner disk space' }
    $report.available_disk_gib = [Math]::Round([double]$disk[-1] / 1MB, 2)
    if ([double]$disk[-1] -lt 5MB) { throw 'Insufficient runner disk space for the smoke' }

    $report.phase = 'prebuilt_applications'
    foreach ($module in 'mall-gateway','mall-order-service','mall-seckill-service') {
        $jar = Join-Path $root "$module/target/$module-1.0.0-SNAPSHOT.jar"
        if (!(Test-Path -LiteralPath $jar -PathType Leaf)) {
            $report.missing_jar_module = $module
            throw 'Prebuilt application jar unavailable'
        }
        $report.jar_sha256[$module] = (Get-FileHash -Algorithm SHA256 -LiteralPath $jar).Hash
    }

    if ($env:GITHUB_ACTIONS -ceq 'true' -and $env:RUNNER_ENVIRONMENT -ceq 'github-hosted') {
        $report.phase = 'select_loopback_ports'
        $range = Get-Content -LiteralPath '/proc/sys/net/ipv4/ip_local_port_range' -Raw
        $env:BENCH_CI_PORT_PREFIX = Select-ChainSmokePorts -EphemeralRange $range
        $report.runtime.port_prefix = [int]$env:BENCH_CI_PORT_PREFIX
    }
    $report.phase = 'start_dependencies_and_applications'
    if (Test-Path -LiteralPath $state) { throw 'Smoke run directory already exists' }
    [void][IO.Directory]::CreateDirectory($state)
    $ownsState = $true
    & chmod 700 -- $state
    if ($LASTEXITCODE -ne 0) { throw 'Cannot secure the smoke run directory' }
    Save-Report
    $startupLog = Join-Path $state 'startup.log'
    try { & $environment up -RunId $runId *> $startupLog }
    finally {
        $startup = Get-Content -LiteralPath $startupLog -ErrorAction SilentlyContinue
        $report.readiness.mysql_schema_ready = $startup -ccontains 'Benchmark MySQL schema ready'
        $report.readiness.launched_applications = @('order','seckill','gateway' | Where-Object { $startup -cmatch "^$_ PID [0-9]+$" })
    }
    for ($attempt = 0; $attempt -lt 5; $attempt++) {
        $redis = & docker exec mall-chain-bench-redis-1 redis-cli PING 2> (Join-Path $state 'redis.log')
        $report.readiness.redis_ping = $LASTEXITCODE -eq 0 -and $redis -ceq 'PONG'
        if ($report.readiness.redis_ping) { break }
        Start-Sleep -Seconds 1
    }
    if (!$report.readiness.redis_ping) { throw 'Redis readiness probe failed' }

    $report.phase = 'gateway_smoke'
    Save-Report
    & node (Join-Path $PSScriptRoot 'capacity.cjs') --smoke --smoke-preflight *> (Join-Path $state 'driver.log')
    $driverExit = $LASTEXITCODE
    $report.driver_exit_code = $driverExit
    $driverReport = Join-Path $state 'smoke.json'
    if ($driverExit -ne 0 -and !(Test-Path -LiteralPath $driverReport)) {
        $failureText = Get-Content -Raw -LiteralPath (Join-Path $state 'driver.log') -ErrorAction SilentlyContinue
        $report.driver_start_failure = switch -Regex ([string]$failureText) {
            'EADDRINUSE' { 'listener_in_use'; break }
            'ECONNREFUSED' { 'dependency_unavailable'; break }
            'MODULE_NOT_FOUND' { 'missing_module'; break }
            'ENOSPC' { 'out_of_space'; break }
            'ENOMEM|heap out of memory' { 'memory_pressure'; break }
            'EACCES|EPERM' { 'permission_denied'; break }
            default { 'missing_driver_report' }
        }
        Save-Report
    }
    if (Test-Path -LiteralPath $driverReport) {
        $driver = Get-Content -Raw -LiteralPath $driverReport | ConvertFrom-Json
        $report.readiness.mysql_cli_ready = $driver.mysql_cli_ready
        $report.readiness.gateway_kafka_admitting = $driver.readiness.guard
        $report.readiness.seckill_backlog_admitting = $driver.readiness.backlog
        $report.readiness.order_health = $driver.readiness.order
        $report.readiness.seckill_health = $driver.readiness.seckill
        $report.readiness.kafka_assigned_partitions = $driver.readiness.kafka.assigned
        $report.readiness.kafka_lag = $driver.readiness.kafka.lag
        $report.readiness.failed_checks = @(@($driver.readiness.failed_checks) + @($driver.readiness.kafka.failed_checks) | Where-Object { $_ })
        $report.readiness.blocker = $driver.readiness.blocker
        $stages = $driver.stages
        if ($stages.Count -gt 2 -or ($stages.Count -ge 1 -and $stages[0].phase -cne 'smoke-preflight') -or
            ($stages.Count -ge 2 -and $stages[1].phase -cne 'smoke')) {
            throw 'Unexpected stages from the capacity driver'
        }
        if ($stages.Count -ge 1) { $report.preflight = Get-SmokeStageEvidence $stages[0] }
        $report.preflight_verified = $driver.preflight_verified -eq $true
        $report.preflight_guards_reopened = $driver.preflight_guards_reopened -eq $true
        if ($stages.Count -eq 2) { $report.result = Get-SmokeStageEvidence $stages[1] }
    }
    if ($driverExit -ne 0 -or !$report.preflight_verified -or !$report.preflight_guards_reopened -or !$report.result) {
        throw 'Capacity driver did not complete its smoke'
    }
    $coldId = $report.preflight.activity_id
    $measuredId = $report.result.activity_id
    if ($coldId -cnotmatch '^[1-9][0-9]{0,18}$' -or $measuredId -cnotmatch '^[1-9][0-9]{0,18}$' -or $coldId -ceq $measuredId) {
        throw 'Smoke stages did not use distinct activities'
    }
    if (!(Test-SmokeStageEvidence $report.preflight 1) -or !(Test-SmokeStageEvidence $report.result 30)) {
        throw 'Smoke evidence did not reconcile both stages'
    }
} catch {
    $failed = $true
    $safeReasons = 'Cannot determine runner memory', 'Insufficient runner memory for the smoke', 'Cannot determine runner disk space',
        'Insufficient runner disk space for the smoke', 'Required runner executable unavailable', 'Java executable unavailable in JAVA_HOME',
        'Docker Compose unavailable', 'Prebuilt application jar unavailable', 'Smoke run directory already exists',
        'Cannot secure the smoke run directory', 'Host RAM reserve reached during database startup', 'MySQL readiness timed out',
        'Invalid ephemeral port range', 'No idle smoke port group outside the ephemeral range',
        'Redis readiness probe failed', 'Unexpected stages from the capacity driver', 'Capacity driver did not complete its smoke',
        'Smoke stages did not use distinct activities', 'Smoke evidence did not reconcile both stages'
    if ($safeReasons -ccontains $_.Exception.Message -or $_.Exception.Message -cmatch '^Docker exited with [0-9]+$') {
        $report.failure_reason = $_.Exception.Message
        if ($report.phase -eq 'start_dependencies_and_applications' -and $_.Exception.Message -cmatch '^Docker exited with [0-9]+$') {
            $report.startup_cause = Get-SmokeStartupCause -Lines $startup
        }
    }
} finally {
    if ($ownsState) {
        $report.cleanup = 'failed'
        try {
            if (Test-Path -LiteralPath (Join-Path $state 'local.env')) {
                & $environment down -RunId $runId *> (Join-Path $state 'cleanup.log')
            }
            $resolved = (Resolve-Path -LiteralPath $state).Path
            if ((Split-Path -Parent $resolved) -cne (Join-Path $root 'target/chain-benchmark') -or
                (Split-Path -Leaf $resolved) -cne $env:BENCH_RUN_KEY) { throw 'Unexpected smoke run directory' }
            Remove-Item -LiteralPath $resolved -Recurse -Force
            $report.cleanup = 'complete'
        } catch {
            $failed = $true
        }
    }
    $env:BENCH_CI_PORT_PREFIX = $previousPortPrefix
    $report.passed = !$failed
    $report.finished_utc = [DateTime]::UtcNow.ToString('o')
    Save-Report
}
if ($failed) { throw "Seckill smoke failed in $($report.phase), cleanup $($report.cleanup). See $output" }
Write-Output "Seckill smoke passed. See $output"
