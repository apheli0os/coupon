function Get-ChainPortMap {
    param([string]$Prefix = $env:BENCH_CI_PORT_PREFIX)
    if ([string]::IsNullOrEmpty($Prefix)) {
        $base = 33000
    } else {
        if ($Prefix -cnotmatch '^2[0-9]\z' -or $env:GITHUB_ACTIONS -cne 'true' -or
            $env:RUNNER_ENVIRONMENT -cne 'github-hosted' -or $env:BENCH_MYSQL_IN_COMPOSE -cne '1') {
            throw 'Unexpected smoke port settings'
        }
        $base = [int]$Prefix * 1000
    }
    return @{
        mysql = $base + 406
        redis = $base + 479
        kafka = $base + 492
        gateway = $base + 180
        seckill = $base + 182
        order = $base + 183
        coupon = $base + 181
        'order-peer' = $base + 187
        'gateway-peer' = $base + 188
    }
}

function Test-ChainLoopbackPorts {
    param([int[]]$Ports)
    $listeners = [Collections.Generic.List[Net.Sockets.TcpListener]]::new()
    try {
        foreach ($port in $Ports) {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $port)
            $listeners.Add($listener)
            $listener.ExclusiveAddressUse = $true
            $listener.Start()
        }
        return $true
    } catch [Net.Sockets.SocketException] {
        return $false
    } finally {
        foreach ($listener in $listeners) { $listener.Stop() }
    }
}

function Select-ChainSmokePorts {
    param([string]$EphemeralRange, [scriptblock]$Check = { param($Ports) Test-ChainLoopbackPorts -Ports $Ports })
    if ($EphemeralRange -notmatch '^\s*([0-9]{1,5})\s+([0-9]{1,5})\s*$') { throw 'Invalid ephemeral port range' }
    $first = [int]$Matches[1]
    $last = [int]$Matches[2]
    if ($first -lt 1 -or $last -gt 65535 -or $last -lt $first) { throw 'Invalid ephemeral port range' }
    foreach ($candidate in 20..29) {
        $ports = Get-ChainPortMap -Prefix ([string]$candidate)
        $values = [int[]]$ports.Values
        if (@($values | Where-Object { $_ -ge $first -and $_ -le $last }).Count) { continue }
        if (& $Check $values) { return [string]$candidate }
    }
    throw 'No idle smoke port group outside the ephemeral range'
}
