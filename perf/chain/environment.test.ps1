param([ValidatePattern('^mall-chain-bench-compose-test-[a-f0-9]{32}$')][string]$RequireHeldMutex)
$ErrorActionPreference = 'Stop'
if ($RequireHeldMutex) {
    $name = if ([Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT) { "Global\$RequireHeldMutex" } else { $RequireHeldMutex }
    $lock = [Threading.Mutex]::OpenExisting($name)
    try {
        if ($lock.WaitOne(0)) {
            $lock.ReleaseMutex()
            throw 'Benchmark mutex was not held by the first PowerShell process'
        }
    } finally { $lock.Dispose() }
    return
}
$testScript = $PSCommandPath
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$testId = [guid]::NewGuid().ToString('N')
$lockBase = 'mall-chain-bench-compose'
$fixtureLock = "$lockBase-test-$testId"
$scratch = Join-Path $root "target/chain-environment-test-$testId"
$chain = Join-Path $scratch 'perf/chain'
$state = Join-Path $chain 'state'
$envFile = Join-Path $state 'local.env'
$scriptFile = Join-Path $chain 'environment.ps1'
$project = 'mall-chain-bench'
$serviceId = 'b' * 64
$networkId = 'c' * 64
$run = [guid]::NewGuid()
$native = @{
    'com.docker.compose.project' = $project
    'com.docker.compose.service' = 'mysql'
    'com.docker.compose.project.working_dir' = $chain
    'com.docker.compose.project.config_files' = (Join-Path $chain 'compose.yml') + ',' + (Join-Path $chain 'compose-mixed.yml')
}
$nativeNetwork = @{
    'com.docker.compose.project' = $project
    'com.docker.compose.network' = 'default'
}
$fixture = @{ containerLabels=$native.Clone(); network=@{ Labels=$nativeNetwork.Clone(); Containers=@{$serviceId=@{}} }
    dbPassword='fixture'; calls=[Collections.Generic.List[string]]::new(); checkMutex=$true }

function docker {
    $global:LASTEXITCODE = 0
    $fixture.calls.Add(($args -join ' '))
    if ($args[0] -eq 'ps') {
        if ($fixture.checkMutex) {
            $fixture.checkMutex = $false
            & (Get-Process -Id $PID).Path -NoProfile -ExecutionPolicy Bypass -File $testScript -RequireHeldMutex $fixtureLock
            if ($LASTEXITCODE -ne 0) { throw 'Host-level mutex fixture failed' }
        }
        if ($fixture.containerLabels) { $serviceId.Substring(0,12) }
    } elseif ($args[0] -eq 'container') {
        if ($args[3] -like '*.Labels*') {
            $serviceId + '|' + ($fixture.containerLabels | ConvertTo-Json -Compress)
        } elseif ($args[3] -like '*.Env*') {
            ConvertTo-Json -Compress -InputObject @("MYSQL_ROOT_PASSWORD=$($fixture.dbPassword)")
        } else { throw 'Unexpected inspection' }
    } elseif ($args[0] -eq 'network') {
        if ($args[1] -eq 'ls') {
            if ($fixture.network) { "$($networkId.Substring(0,12))|${project}_default" }
        } else { $fixture.network | ConvertTo-Json -Compress -Depth 4 }
    } elseif ($args[0] -eq 'compose' -and $args -contains 'up') {
        $fixture.containerLabels = $native.Clone()
        $fixture.containerLabels['io.mall.chain.owner'] = $env:BENCH_COMPOSE_OWNER
        $fixture.containerLabels['io.mall.chain.run'] = $env:BENCH_COMPOSE_RUN
        $labels = $nativeNetwork.Clone()
        $labels['io.mall.chain.owner'] = $env:BENCH_COMPOSE_OWNER
        $labels['io.mall.chain.run'] = $env:BENCH_COMPOSE_RUN
        $fixture.network = @{ Labels=$labels; Containers=@{$serviceId=@{}} }
    } elseif ($args[0] -eq 'compose' -and $args -contains 'down') {
        $fixture.containerLabels = $null
        $fixture.network = $null
    }
}

function Assert-Failure([string]$Action, [string]$Expected) {
    $fixture.calls.Clear()
    $errorText = ''
    try { & $scriptFile $Action -RunId $run }
    catch { $errorText = $_.Exception.Message + [Environment]::NewLine + $_.ScriptStackTrace }
    if ($errorText -notlike $Expected) { throw "Expected $Expected, got $errorText" }
    if ($fixture.calls -match '^(compose|cp|exec) ') { throw 'Ownership failure attempted to mutate resources' }
    if (!(Test-Path -LiteralPath $envFile)) { throw 'Ownership failure removed local state' }
}

function Assert-LaunchAdmissionMode {
    $launch = Join-Path $chain 'start-apps.ps1'
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'start-apps.ps1') -Destination $launch
    'BENCH_DB_PASSWORD=fixture' | Set-Content -LiteralPath $envFile
    $started = [Collections.Generic.List[object]]::new()
    function Start-Process {
        param($FilePath,$ArgumentList,$WorkingDirectory,$WindowStyle,[switch]$PassThru,$RedirectStandardOutput,$RedirectStandardError)
        $started.Add($ArgumentList)
        [pscustomobject]@{ Id = $started.Count }
    }
    $keys = 'SECKILL_ADMISSION_MODE','GATEWAY_ADAPTIVE_KAFKA_TOPIC','GATEWAY_ADAPTIVE_KAFKA_GROUP','KAFKA_CONCURRENCY',
        'BENCH_CI_PORT_PREFIX','BENCH_MYSQL_IN_COMPOSE','GITHUB_ACTIONS','RUNNER_ENVIRONMENT',
        'MYSQL_PORT','REDIS_PORT','KAFKA_BOOTSTRAP'
    $previous = @{}
    foreach ($key in $keys) {
        $previous[$key] = [Environment]::GetEnvironmentVariable($key)
        [Environment]::SetEnvironmentVariable($key,$null)
    }
    try {
        & $launch seckill | Out-Null
        & $launch gateway | Out-Null
        $env:SECKILL_ADMISSION_MODE = 'redis-sharded'
        & $launch gateway-peer | Out-Null
        if ($started[0] -cnotcontains '--mall.seckill.admission.mode=sql-durable' -or
            $started[1] -cnotcontains '--mall.gateway.adaptive.kafka.topic=seckill-admission-v2' -or
            $started[1] -cnotcontains '--mall.gateway.adaptive.kafka.group=order-admission-v2-group' -or
            $started[2] -match '^--mall\.gateway\.adaptive\.kafka\.(topic|group)=') {
            throw 'Benchmark launcher chose inconsistent admission or Kafka settings'
        }
        & $launch order | Out-Null
        & $launch order-peer | Out-Null
        $defaultConcurrency = '--spring.kafka.listener.concurrency=8'
        if ($started[3] -cnotcontains $defaultConcurrency -or $started[4] -cnotcontains $defaultConcurrency) {
            throw 'Benchmark order consumers must default to eight workers'
        }
        Remove-Item -LiteralPath (Join-Path $state 'order.pid')
        $env:KAFKA_CONCURRENCY = '4'
        & $launch order | Out-Null
        if ($started[5] -match '^--spring\.kafka\.listener\.concurrency=') {
            throw 'Benchmark launcher overrode KAFKA_CONCURRENCY'
        }
        $env:BENCH_CI_PORT_PREFIX = '22'
        $env:BENCH_MYSQL_IN_COMPOSE = '1'
        $env:GITHUB_ACTIONS = 'true'
        $env:RUNNER_ENVIRONMENT = 'github-hosted'
        & $launch coupon | Out-Null
        if ($started[6] -cnotcontains '--server.port=22181' -or
            $started[6] -cnotcontains '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[0].uri=http://127.0.0.1:22182' -or
            $started[6] -cnotcontains '--spring.cloud.discovery.client.simple.instances.mall-order-service[0].uri=http://127.0.0.1:22183' -or
            $env:MYSQL_PORT -cne '22406' -or $env:REDIS_PORT -cne '22479' -or $env:KAFKA_BOOTSTRAP -cne '127.0.0.1:22492') {
            throw 'Hosted launcher lost the selected port block'
        }
    } finally {
        foreach ($key in $keys) { [Environment]::SetEnvironmentVariable($key,$previous[$key]) }
    }
}

New-Item -ItemType Directory -Path $state -Force | Out-Null
try {
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'chain-ports.ps1') -Destination (Join-Path $chain 'chain-ports.ps1')
    $source = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'environment.ps1'))
    $mutexLiteral = [regex]::Escape($lockBase) + "'"
    if ([regex]::Matches($source,$mutexLiteral).Count -ne 2) { throw 'Cannot isolate the benchmark mutex for this fixture' }
    [IO.File]::WriteAllText($scriptFile,$source.Replace("$lockBase'","$fixtureLock'"))
    'Join-Path $PSScriptRoot "state"' | Set-Content -LiteralPath (Join-Path $chain 'state-path.ps1')
    '$null' | Set-Content -LiteralPath (Join-Path $chain 'start-apps.ps1')
    '$null' | Set-Content -LiteralPath (Join-Path $chain 'stop-apps.ps1')
    if ((Get-Command docker).CommandType -ne 'Function') { throw 'Docker fixture is missing' }

    @("BENCH_RUN_ID=$run",'BENCH_DB_PASSWORD=fixture') | Set-Content -LiteralPath $envFile
    $fixture.containerLabels['com.docker.compose.project.working_dir'] = Join-Path $scratch 'foreign'
    Assert-Failure down '*checkout of legacy benchmark containers*'
    Assert-Failure monitor '*checkout of legacy benchmark containers*'
    $fixture.containerLabels = $native.Clone()
    $fixture.dbPassword = 'other-run'
    Assert-Failure down '*state does not match its database*'
    $fixture.dbPassword = 'fixture'
    $fixture.network.Containers['d' * 64] = @{}
    Assert-Failure down '*unowned container*'
    $fixture.network.Containers.Remove('d' * 64)
    & $scriptFile monitor
    if ($fixture.calls -match '^compose .*compose-network\.yml') { throw 'Legacy monitor would redefine the in-use network' }
    & $scriptFile down -RunId $run
    if (Test-Path -LiteralPath $envFile) { throw 'Legacy cleanup did not remove its local state' }
    if (!($fixture.calls -match '^compose .* down -v$')) { throw 'Legacy cleanup skipped owned resources' }

    & $scriptFile up
    $settings = ConvertFrom-StringData (Get-Content -LiteralPath $envFile -Raw)
    if ($settings.BENCH_COMPOSE_RUN -cnotmatch '^[a-f0-9]{32}$' -or
        $settings.BENCH_COMPOSE_OWNER -cnotmatch '^[a-f0-9]{64}$') { throw 'Direct startup did not persist ownership' }
    if (!($fixture.calls -match '^compose .*compose-network\.yml up -d$')) { throw 'Direct startup skipped the owned network' }
    $run = [guid]::Parse($settings.BENCH_RUN_ID)
    $fixture.containerLabels['io.mall.chain.run'] = 'e' * 32
    Assert-Failure down '*another checkout or run*'
    Assert-Failure monitor '*another checkout or run*'
    $fixture.containerLabels['io.mall.chain.run'] = $settings.BENCH_COMPOSE_RUN
    & $scriptFile monitor
    if (!($fixture.calls -match '^compose .* create prometheus grafana$')) { throw 'Owned monitor was not created' }
    & $scriptFile down
    if ((Test-Path -LiteralPath $envFile) -or $fixture.containerLabels -or $fixture.network) { throw 'Direct cleanup left owned state' }
    Assert-LaunchAdmissionMode
    Write-Output 'Verified cross-process mutex and direct up/down/monitor, legacy cleanup, and cross-checkout/run refusal with mocked Docker.'
} finally {
    $resolved = (Resolve-Path -LiteralPath $scratch).Path
    if ((Split-Path -Parent $resolved) -ne (Join-Path $root 'target') -or
        (Split-Path -Leaf $resolved) -cne "chain-environment-test-$testId") { throw 'Unexpected fixture cleanup target' }
    Remove-Item -LiteralPath $resolved -Recurse -Force
}
