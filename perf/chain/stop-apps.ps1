param([ValidateSet('all','coupon','order','order-peer','seckill','gateway','gateway-peer')][string]$Service = 'all', [switch]$MeasureExit)

$ErrorActionPreference = 'Stop'
$ports = @{ gateway = 33180; 'gateway-peer' = 33188; order = 33183; 'order-peer' = 33187; seckill = 33182; coupon = 33181 }
$windowsHost = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$benchDir = & (Join-Path $PSScriptRoot 'state-path.ps1')
$failures = @()
foreach ($name in 'gateway-peer','gateway','order-peer','order','seckill','coupon') {
    if ($Service -ne 'all' -and $Service -ne $name) { continue }
    $benchPidFile = Join-Path $benchDir "$name.pid"
    if (!(Test-Path -LiteralPath $benchPidFile)) { continue }
    try {
        $childId = [int](Get-Content -LiteralPath $benchPidFile)
        $module = if ($name -like 'gateway*') { 'mall-gateway' } elseif ($name -eq 'order-peer') { 'mall-order-service' } else { "mall-$name-service" }
        $jar = Join-Path $repo "$module/target/$module-1.0.0-SNAPSHOT.jar"
        $child = Get-Process -Id $childId -ErrorAction SilentlyContinue
        if ($child) {
            try {
                $null = $child.Handle
                if (!$child.HasExited) {
                    if ($windowsHost) {
                        $process = Get-CimInstance Win32_Process -Filter "ProcessId=$childId"
                        $owned = $process.CommandLine -match [regex]::Escape("$module-1.0.0-SNAPSHOT.jar") -and
                            $process.CommandLine -match "server\.port=$($ports[$name])"
                    } else {
                        $commandLine = Get-Content -Raw -LiteralPath "/proc/$childId/cmdline" -ErrorAction SilentlyContinue
                        $arguments = $commandLine -csplit "`0"
                        $appHome = Join-Path $benchDir "runtime-$name"
                        $owned = $arguments -ccontains $jar -and $arguments -ccontains "--server.port=$($ports[$name])" -and
                            $arguments -ccontains "-Duser.home=$appHome"
                    }
                    if (!$owned -and !$child.HasExited) { throw "Unexpected JVM process for $name." }
                }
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
        Remove-Item -LiteralPath $benchPidFile
    } catch {
        $failures += $_.Exception.Message
    }
}
if ($failures.Count) { throw ($failures -join ' | ') }
