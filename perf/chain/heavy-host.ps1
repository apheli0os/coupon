function Get-HeavyHostLockPath([string]$RepoRoot) {
    Join-Path $RepoRoot 'target/scheme-a-ha-review/sol-heavy.lock'
}

function Assert-HeavyHostWait([datetime]$Deadline, [string]$CancelFile, [string]$Reason) {
    if ($CancelFile -and (Test-Path -LiteralPath $CancelFile)) { throw "$Reason cancelled by $CancelFile" }
    if ([datetime]::UtcNow -ge $Deadline) { throw "$Reason deadline exceeded" }
}

function Enter-HeavyHostLock([string]$RepoRoot, [datetime]$Deadline, [string]$CancelFile) {
    $lockFile = Get-HeavyHostLockPath $RepoRoot
    $null = New-Item -ItemType Directory -Force -Path (Split-Path -Parent $lockFile)
    while ($true) {
        Assert-HeavyHostWait $Deadline $CancelFile 'Shared heavy-host lock'
        try { return [IO.File]::Open($lockFile, 'OpenOrCreate', 'ReadWrite', 'None') }
        catch [IO.IOException] {
            if (($_.Exception.GetBaseException().HResult -band 65535) -notin 11,32,33) { throw }
            Start-Sleep -Seconds 2
        }
    }
}

function Measure-HeavyHost([string]$RepoRoot, [string]$Phase) {
    $memory = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
    $disk = Get-CimInstance Win32_PerfFormattedData_PerfDisk_PhysicalDisk -Filter "Name = '_Total'"
    $drives = [ordered]@{}
    $locations = @($RepoRoot, $env:LOCALAPPDATA, $env:BENCH_DOCKER_DATA_DIR, 'D:/wsl/DockerDesktopWSL')
    $names = $locations | ForEach-Object { if ($_ -match '^([a-zA-Z]):') { $Matches[1] } } | Sort-Object -Unique
    foreach ($name in $names) {
        $drive = Get-PSDrive $name -PSProvider FileSystem -ErrorAction SilentlyContinue
        if ($drive) { $drives[$name] = $drive.Free / 1GB }
    }
    [ordered]@{
        utc = [datetime]::UtcNow.ToString('o')
        phase = $Phase
        ramGiB = $memory
        diskGiB = $drives
        diskReadMBs = $(if ($disk) { $disk.DiskReadBytesPersec / 1000000 })
        diskWriteMBs = $(if ($disk) { $disk.DiskWriteBytesPersec / 1000000 })
        diskPct = $disk.PercentDiskTime
        diskQueue = $disk.CurrentDiskQueueLength
    }
}

function Test-DiskIdleGuard($Sample) {
    foreach ($field in 'diskReadMBs','diskWriteMBs','diskPct','diskQueue') {
        if ($null -eq $Sample.$field -or $Sample.$field -lt 0) { return $false }
    }
    return $Sample.diskQueue -lt 4 -and
        ($Sample.diskPct -lt 90 -or ($Sample.diskReadMBs + $Sample.diskWriteMBs) -lt 500)
}
