$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'ci-smoke-diagnostics.ps1')
$cases = [ordered]@{
    'Error response from daemon: toomanyrequests: limit' = 'registry_limited'
    'manifest unknown: no build' = 'registry_access'
    'Cannot connect to the Docker daemon' = 'daemon_unavailable'
    'write failed: no space left on device' = 'disk_exhausted'
    'address already in use' = 'port_conflict'
    'lookup registry: no such host' = 'dns_lookup'
    'failed to resolve reference' = 'image_transfer'
    'dependency failed to start: status 1' = 'dependency_not_ready'
    'ERROR 1045 (28000)' = 'schema_failure'
    'connection error: i/o timeout' = 'connection_timeout'
    'cannot allocate memory' = 'memory_exhausted'
    'unknown failure' = 'unclassified'
}
foreach ($sample in $cases.Keys) {
    $privateText = [guid]::NewGuid().ToString('N')
    $result = @(Get-SmokeStartupCause -Lines @('waiting', "$sample $privateText"))
    if ($result.Count -ne 1 -or $result[0] -cne $cases[$sample]) { throw 'Unsafe or missing category' }
}
if ((Get-SmokeStartupCause -Lines @()) -cne 'unclassified') { throw 'Empty output is unknown' }
if ((Get-SmokeStartupCause -Lines @('failed to pull', '429 Too Many Requests')) -cne 'registry_limited') {
    throw 'Generic image failures must not obscure registry throttling'
}
Write-Output 'Smoke startup diagnostics return a single allowlisted category.'

. (Join-Path $PSScriptRoot 'chain-ports.ps1')
$before = @{}
foreach ($name in 'GITHUB_ACTIONS', 'RUNNER_ENVIRONMENT', 'BENCH_MYSQL_IN_COMPOSE', 'BENCH_CI_PORT_PREFIX') {
    $before[$name] = [Environment]::GetEnvironmentVariable($name)
}
try {
    $env:BENCH_CI_PORT_PREFIX = $null
    $ports = Get-ChainPortMap
    if ($ports.gateway -ne 33180 -or $ports.order -ne 33183 -or $ports.seckill -ne 33182 -or
        $ports.mysql -ne 33406 -or $ports.redis -ne 33479 -or $ports.kafka -ne 33492) {
        throw 'Default benchmark ports changed'
    }
    $env:GITHUB_ACTIONS = 'true'
    $env:RUNNER_ENVIRONMENT = 'github-hosted'
    $env:BENCH_MYSQL_IN_COMPOSE = '1'
    $candidate = Select-ChainSmokePorts -EphemeralRange "20001`t20999" -Check {
        param([int[]]$Ports)
        if ($Ports.Count -ne 9 -or $Ports -contains 20406) { throw 'Unsafe port candidate' }
        return $Ports -notcontains 21492
    }
    if ($candidate -cne '22') { throw 'Expected the first available non-overlapping group' }
    $env:BENCH_CI_PORT_PREFIX = $candidate
    $ports = Get-ChainPortMap
    if ($ports.gateway -ne 22180 -or $ports.seckill -ne 22182 -or $ports.order -ne 22183 -or
        $ports.mysql -ne 22406 -or $ports.redis -ne 22479 -or $ports.kafka -ne 22492) {
        throw 'Hosted port calculation mismatch'
    }
    foreach ($range in '0 10', '49920 40000', '32768 65536', 'none', '1024 65535') {
        $failed = $false
        try { $null = Select-ChainSmokePorts -EphemeralRange $range -Check { $true } }
        catch { $failed = $true }
        if (!$failed) { throw 'Expected invalid or unavailable range to fail' }
    }
    $failed = $false
    try { $null = Select-ChainSmokePorts -EphemeralRange '32768 60999' -Check { $false } }
    catch { $failed = $true }
    if (!$failed) { throw 'Occupied port groups must not be selected' }
    $env:RUNNER_ENVIRONMENT = 'self-hosted'
    $failed = $false
    try { $null = Get-ChainPortMap }
    catch { $failed = $true }
    if (!$failed) { throw 'Hosted port overrides must be isolated' }
} finally {
    foreach ($name in $before.Keys) { [Environment]::SetEnvironmentVariable($name, $before[$name]) }
}
Write-Output 'Smoke ports exclude ephemeral and occupied groups and preserve the default bindings.'
