param([ValidateSet('all','coupon','order','order-peer','seckill','gateway','gateway-peer')][string]$Service = 'all', [switch]$MeasureExit)

$ErrorActionPreference = 'Stop'
$ports = @{ gateway = 33180; 'gateway-peer' = 33188; order = 33183; 'order-peer' = 33187; seckill = 33182; coupon = 33181 }
$benchDir = & (Join-Path $PSScriptRoot 'state-path.ps1')
foreach ($name in 'gateway-peer','gateway','order-peer','order','seckill','coupon') {
    if ($Service -ne 'all' -and $Service -ne $name) { continue }
    $benchPidFile = Join-Path $benchDir "$name.pid"
    if (!(Test-Path -LiteralPath $benchPidFile)) { continue }
    $childId = [int](Get-Content -LiteralPath $benchPidFile)
    $process = Get-CimInstance Win32_Process -Filter "ProcessId=$childId"
    if ($process) {
        $module = if($name -like 'gateway*'){ 'mall-gateway' } elseif ($name -eq 'order-peer'){ 'mall-order-service' } else { "mall-$name-service" }
        if ($process.CommandLine -notmatch [regex]::Escape("$module-1.0.0-SNAPSHOT.jar") -or
            $process.CommandLine -notmatch "server\.port=$($ports[$name])") {
            throw "Unexpected JVM process for $name."
        }
        $child = Get-Process -Id $childId -ErrorAction SilentlyContinue
        if ($child) {
            try {
                $null = $child.Handle
                $killStart = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
                if (!$child.HasExited) { $child.Kill() }
                if (!$child.WaitForExit(10000)) { throw "Process $childId failed to exit" }
                if ($MeasureExit) {
                    [ordered]@{kill_start_ms=$killStart;exit_confirmed_ms=[DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()} | ConvertTo-Json -Compress
                }
            } finally {
                $child.Dispose()
            }
        }
    }
    Remove-Item -LiteralPath $benchPidFile
}
