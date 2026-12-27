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
