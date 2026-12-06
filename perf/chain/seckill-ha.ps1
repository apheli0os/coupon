param([switch]$Gate, [switch]$Build, [switch]$Drill, [switch]$KeepDocker)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
. (Join-Path $PSScriptRoot 'heavy-host.ps1')
$review = Join-Path $root 'target/scheme-a-ha-review'
$evidence = Join-Path $review 'w2'
[void](New-Item -ItemType Directory -Force -Path $evidence)
if (-not ($Gate -or $Build -or $Drill)) { $Drill = $true }

$runId = 'mall-mysql-ha-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
$run = Join-Path $evidence $runId
[void](New-Item -ItemType Directory -Path $run)
$cancel = Join-Path $run 'cancel'
$status = 1
$ownedDesktop = $false
$engineReady = $false
$heavy = $null
$hostRecord = [ordered]@{ runId = $runId; startedUtc = [DateTime]::UtcNow.ToString('o'); samples = @(); steps = @();
    dockerSessionReused = $false; dockerEngineStopped = $false }
$runtimeFloor = [math]::Max(4.5, [double]$env:BENCH_FREE_GIB)
$attemptIds = @($runId)
$env:BENCH_W2_HEAVY_LOCK_HELD = '1'
$env:BENCH_W2_RUN_ID = $runId
$env:BENCH_W2_CANCEL = $cancel

function Measure-W2Host([string]$Phase) {
    $point = Measure-HeavyHost $root $Phase
    $hostRecord.samples += $point
    return $point
}

function Assert-W2Headroom([double]$Minimum, [string]$Phase = 'runtime', [switch]$RequireIdleDisk) {
    $point = Measure-W2Host $Phase
    if ($point.ramGiB -lt $minimum -or ($point.diskGiB.Values | Measure-Object -Minimum).Minimum -lt 5) {
        throw 'Insufficient physical memory or SSD headroom'
    }
    if ($RequireIdleDisk -and -not (Test-DiskIdleGuard $point)) {
        throw 'Physical disk is saturated or disk telemetry is unavailable'
    }
}

function Get-W2RequiredRamGiB([ValidateSet('ready','stopped')][string]$State, [double]$RuntimeFloor = 4.5) {
    $postDockerFloor = [math]::Max(10.0, $RuntimeFloor + 5.5)
    if ($State -eq 'stopped') { return $postDockerFloor + 2.5 }
    return $postDockerFloor
}

function Test-W2ShouldStopDocker([bool]$OwnedDesktop, [bool]$KeepDocker) {
    return $OwnedDesktop -and -not $KeepDocker
}

function Start-W2Process([string]$Name, [string]$Exe, [string[]]$Arguments) {
    $stdout = Join-Path $run "$Name.log"
    $stderr = Join-Path $run "$Name.err"
    $p = Start-Process -FilePath $Exe -ArgumentList $Arguments -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    [void]$p.Handle
    $hostRecord.steps += [ordered]@{ name = $Name; pid = $p.Id; startedUtc = [DateTime]::UtcNow.ToString('o');
        stdout = "$Name.log"; stderr = "$Name.err" }
    return $p
}

function Stop-W2Process($Process) {
    if ($Process -and -not $Process.HasExited) {
        $stop = Start-Process -FilePath taskkill.exe -ArgumentList @('/F','/T','/PID',[string]$Process.Id) -WindowStyle Hidden -PassThru
        if (-not $stop.WaitForExit(5000)) { $stop.Kill() }
        [void]$Process.WaitForExit(15000)
    }
}

function Invoke-W2Process([string]$Name, [string]$Exe, [string[]]$Arguments, [int]$Minutes, [switch]$Graceful) {
    $p = Start-W2Process $Name $Exe $Arguments
    $until = [DateTime]::UtcNow.AddMinutes($Minutes)
    try {
        while (-not $p.WaitForExit(2500)) {
            try {
                Assert-W2Headroom $runtimeFloor
                if ([DateTime]::UtcNow -ge $until) { throw "$Name deadline exceeded" }
                if ((Get-Item (Join-Path $run "$Name.log")).Length + (Get-Item (Join-Path $run "$Name.err")).Length -gt 24MB) { throw "$Name log limit exceeded" }
            } catch {
                $hostRecord.interruption = $_.Exception.Message
                if ($Graceful) {
                    [IO.File]::WriteAllText($cancel, $hostRecord.interruption)
                    [void]$p.WaitForExit(75000)
                }
                throw
            }
        }
        $p.WaitForExit()
        $hostRecord.steps[-1].exitCode = $p.ExitCode
        return $p.ExitCode
    } finally {
        if (-not $p.HasExited -and $Graceful -and -not (Test-Path -LiteralPath $cancel)) {
            [IO.File]::WriteAllText($cancel, 'Host runner cancelled')
            [void]$p.WaitForExit(75000)
        }
        Stop-W2Process $p
    }
}

function Read-W2Probe([string]$Exe, [string]$Arguments) {
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = (Get-Command $Exe).Source
    $info.Arguments = $Arguments
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $probe = [Diagnostics.Process]::Start($info)
    [void]$probe.Handle
    $startedUtc = [DateTime]::UtcNow.ToString('o')
    try {
        $finished = $probe.WaitForExit(3500)
        if (-not $finished) { Stop-W2Process $probe }
        $code = $null
        $outText = $null
        $errText = $null
        if ($finished) {
            $code = $probe.ExitCode
            $outText = $probe.StandardOutput.ReadToEnd().Trim()
            $errText = $probe.StandardError.ReadToEnd().Trim()
        }
        return [ordered]@{ startedUtc = $startedUtc; completedUtc = [DateTime]::UtcNow.ToString('o');
            command = "$Exe $Arguments"; timedOut = -not $finished; exitCode = $code; stdout = $outText; stderr = $errText }
    } finally { $probe.Dispose() }
}

function Resolve-W2DockerState($Probe, [bool]$PipePresent, [int]$DesktopProcessCount) {
    if (-not $Probe.timedOut -and $Probe.exitCode -eq 0 -and $Probe.stdout -eq 'linux') { return 'ready' }
    if (-not $PipePresent -and $DesktopProcessCount -eq 0) { return 'stopped' }
    return 'unverified'
}

function Get-W2DockerObservation {
    $probe = Read-W2Probe docker '--context desktop-linux version --format "{{.Server.Os}}"'
    $pipe = Test-Path '\\.\pipe\dockerDesktopLinuxEngine'
    $desktop = @(Get-Process -Name 'Docker Desktop','com.docker.backend','com.docker.build' -ErrorAction SilentlyContinue |
        ForEach-Object { "$($_.ProcessName):$($_.Id)" })
    $probe.linuxPipe = $pipe
    $probe.desktopProcesses = $desktop
    $probe.engineState = Resolve-W2DockerState $probe $pipe $desktop.Count
    [IO.File]::AppendAllText((Join-Path $run 'engine-probes.ndjson'), ($probe | ConvertTo-Json -Compress) + [Environment]::NewLine,
        [Text.UTF8Encoding]::new($false))
    return $probe.engineState
}

function Wait-W2Docker([string]$Expected, [int]$Seconds) {
    $until = [DateTime]::UtcNow.AddSeconds($Seconds)
    do {
        $observed = Get-W2DockerObservation
        if ($observed -eq $Expected) { break }
        $null = Measure-W2Host 'teardown'
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $until)
    return $observed
}

function Finish-W2DesktopCommand($Process, [int]$TimeoutMs) {
    $step = $hostRecord.steps[-1]
    try {
        $step.timedOut = -not $Process.WaitForExit($TimeoutMs)
        if ($step.timedOut) { throw "$($step.name) did not exit within $TimeoutMs ms" }
        $step.exitCode = $Process.ExitCode
    } finally {
        $step.completedUtc = [DateTime]::UtcNow.ToString('o')
        $Process.Dispose()
    }
}

function Select-W2DockerStartupAction([string]$State, [bool]$CliStarted, [bool]$CliExited, [bool]$FallbackStarted) {
    if ($State -eq 'ready') { return 'use-engine' }
    if ($State -ne 'stopped') { return 'wait' }
    if (-not $CliStarted) { return 'start-cli' }
    if ($CliExited -and -not $FallbackStarted) { return 'launch-desktop' }
    return 'wait'
}

function Start-W2DockerWhenStopped {
    $until = [DateTime]::UtcNow.AddSeconds(125)
    $startup = $null
    $fallbackStarted = $false
    try {
        do {
            Assert-HeavyHostWait $until $cancel 'Docker startup'
            $observed = Get-W2DockerObservation
            if (-not $hostRecord.Contains('dockerInitialState')) { $hostRecord.dockerInitialState = $observed }
            $choice = Select-W2DockerStartupAction $observed ([bool]$startup) ([bool]$startup -and $startup.HasExited) $fallbackStarted
            if ($choice -eq 'use-engine') {
                Assert-W2Headroom (Get-W2RequiredRamGiB 'ready' $runtimeFloor) 'preflight' -RequireIdleDisk
                break
            }
            if ($choice -in 'start-cli','launch-desktop') {
                Assert-W2Headroom (Get-W2RequiredRamGiB 'stopped' $runtimeFloor) 'preflight' -RequireIdleDisk
            } else { Assert-W2Headroom $runtimeFloor 'startup' }
            if ($choice -eq 'start-cli') {
                $hostRecord.dockerStateAtStartRequest = $observed
                $startup = Start-W2Process docker-start docker @('desktop','start','--timeout','120')
                $script:ownedDesktop = $true
                $hostRecord.dockerStartedByRunner = $true
                $until = [DateTime]::UtcNow.AddSeconds(125)
            }
            if ($choice -eq 'launch-desktop') {
                $fallbackStarted = $true
                $desktopExe = Join-Path $env:ProgramFiles 'Docker/Docker/Docker Desktop.exe'
                if (Test-Path -LiteralPath $desktopExe) {
                    $desktopProcess = Start-Process -FilePath $desktopExe -WindowStyle Hidden -PassThru
                    $hostRecord.desktopLauncher = [ordered]@{ pid = $desktopProcess.Id; startedUtc = [DateTime]::UtcNow.ToString('o') }
                }
            }
            Start-Sleep -Seconds 2
        } while ([DateTime]::UtcNow -lt $until)
    } finally {
        if ($startup) { Finish-W2DesktopCommand $startup 125000 }
    }
    return $observed
}

function Set-W2Tools {
    $activeJava = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java).Source }
    $env:JAVA_TOOL_OPTIONS = '-XX:ActiveProcessorCount=4 -Xmx1024m'
    $version = @(& $activeJava --version)
    if ($LASTEXITCODE -ne 0 -or $version[0] -notmatch '^(openjdk|java) 17(?:\.| )') { throw 'Set JAVA_HOME to a JDK 17 installation' }
    $env:Path = (Split-Path -Parent $activeJava) + ';' + $env:Path
    $hostRecord.java = $version[0]
    $hostTools = @{
        BENCH_MYSQL_CLI = 'MySQL Server 8.0/bin/mysql.exe'
        BENCH_MYSQLSH = 'MySQL Shell 8.0/bin/mysqlsh.exe'
        BENCH_MYSQLROUTER = 'MySQL Router 8.0/bin/mysqlrouter.exe'
    }
    foreach ($spec in $hostTools.GetEnumerator()) {
        $defaultPath = Join-Path $env:ProgramFiles ('MySQL/' + $spec.Value)
        if (-not [Environment]::GetEnvironmentVariable($spec.Key) -and (Test-Path -LiteralPath $defaultPath)) {
            [Environment]::SetEnvironmentVariable($spec.Key, $defaultPath)
        }
    }
}

function Clear-W2Containers([string]$AttemptId) {
    if ($AttemptId -notmatch '^mall-mysql-ha-[a-f0-9]{12}$') { throw 'Unexpected cleanup run identifier' }
    $owned = @(& docker ps -aq --no-trunc --filter "label=mall.drill=$AttemptId")
    if ($LASTEXITCODE -ne 0) { throw 'Cannot enumerate run-owned containers' }
    foreach ($container in $owned) {
        if ($container -notmatch '^[a-f0-9]{64}$') { throw 'Unexpected container ID during cleanup' }
        $labels = & docker inspect --format '{{json .Config.Labels}}' $container
        if ($LASTEXITCODE -ne 0 -or ($labels | ConvertFrom-Json).'mall.drill' -ne $AttemptId) { throw 'Cannot establish run-owned container identity' }
        & docker rm -fv $container | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'Run-owned container cleanup failed' }
    }
    $left = @(& docker ps -aq --filter "label=mall.drill=$AttemptId")
    if ($LASTEXITCODE -ne 0 -or $left.Count -ne 0) { throw "Run-owned containers remain for $AttemptId" }
}

try {
    Write-Output "W2 evidence $run"
    $heavy = Enter-HeavyHostLock $root ([DateTime]::UtcNow.AddMinutes(20)) $cancel
    Assert-W2Headroom $(if ($Gate -or $Build) { [math]::Max(6.75, $runtimeFloor) } else { $runtimeFloor }) 'preflight' -RequireIdleDisk
    if ($Gate -or $Build) { Set-W2Tools }
    if ($Gate) {
        $status = Invoke-W2Process gate powershell @('-NoProfile','-ExecutionPolicy','Bypass','-File',('"' + (Join-Path $root 'scripts/verify-all.ps1') + '"')) 20
        if ($status -ne 0) { throw 'Java 17 verification gate failed' }
    }
    if ($Build) {
        Assert-W2Headroom ([math]::Max(6.75, $runtimeFloor)) 'preflight' -RequireIdleDisk
        $status = Invoke-W2Process build cmd.exe @('/d','/c','mvn -B -o -pl mall-order-service,mall-seckill-service,mall-gateway -am package -Dskip.ut=true -Dskip.it=true') 15
        if ($status -ne 0) { throw 'Java 17 package build failed' }
    }
    if ($Drill) {
        Remove-Item Env:DOCKER_HOST -ErrorAction SilentlyContinue
        $env:DOCKER_CONTEXT = 'desktop-linux'
        $hostRecord.dockerStartedByRunner = $false
        $hostRecord.dockerStartupState = Start-W2DockerWhenStopped
        $engineReady = $hostRecord.dockerStartupState -eq 'ready'
        if (-not $engineReady) { throw 'Local Docker Linux engine did not become ready' }
        $hostRecord.dockerSessionReused = -not (Test-W2ShouldStopDocker $ownedDesktop $KeepDocker)
        $hostRecord.dockerEngineReadyUtc = [DateTime]::UtcNow.ToString('o')
        Set-W2Tools
        Assert-W2Headroom (Get-W2RequiredRamGiB 'ready' $runtimeFloor) 'preflight' -RequireIdleDisk
        $drillArgs = @(('"' + (Join-Path $PSScriptRoot 'mysql-ha.cjs') + '"'),'--seckill-v2')
        $hostRecord.drillAttempts = @()
        $status = Invoke-W2Process drill node $drillArgs 16 -Graceful
        $hostRecord.drillAttempts += [ordered]@{ runId = $runId; exitCode = $status }
        if ($status -eq 75) {
            Assert-W2Headroom (Get-W2RequiredRamGiB 'ready' $runtimeFloor) 'preflight' -RequireIdleDisk
            $retryId = 'mall-mysql-ha-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
            $attemptIds += $retryId
            $env:BENCH_W2_RUN_ID = $retryId
            Write-Output "Retrying the cleanly rolled back port conflict as $retryId"
            $status = Invoke-W2Process drill-retry node $drillArgs 16 -Graceful
            $hostRecord.drillAttempts += [ordered]@{ runId = $retryId; exitCode = $status }
        }
    }
    else { $status = 0 }
} catch {
    $hostRecord.error = $_.Exception.Message
    Write-Output $hostRecord.error
    $status = 1
} finally {
    try {
        if ($Drill -and ($engineReady -or $ownedDesktop)) {
            $hostRecord.dockerCleanupInitialState = Get-W2DockerObservation
            $readyAtCleanup = $hostRecord.dockerCleanupInitialState -eq 'ready'
            if ($readyAtCleanup) {
                $cleanupErrors = @()
                foreach ($attempt in $attemptIds) {
                    try { Clear-W2Containers $attempt }
                    catch { $cleanupErrors += $_.Exception.Message }
                }
                $hostRecord.ownedContainersRemoved = $cleanupErrors.Count -eq 0
                if ($cleanupErrors) { throw ($cleanupErrors -join ' | ') }
            }
            elseif ($engineReady) { throw 'Local Linux engine became unreachable before run-owned cleanup could be verified' }
            if (Test-W2ShouldStopDocker $ownedDesktop $KeepDocker) {
                $safeToStop = -not $engineReady
                if ($readyAtCleanup) {
                    $running = @(& docker ps -q)
                    $safeToStop = $LASTEXITCODE -eq 0 -and $running.Count -eq 0
                }
                if ($safeToStop) {
                    $hostRecord.dockerShutdownState = $hostRecord.dockerCleanupInitialState
                    if ($hostRecord.dockerShutdownState -ne 'stopped') {
                        $shutdown = Start-W2Process docker-stop docker @('desktop','stop','--timeout','60')
                        Finish-W2DesktopCommand $shutdown 65000
                        $hostRecord.dockerShutdownState = Wait-W2Docker 'stopped' 20
                    }
                    $hostRecord.dockerEngineStopped = $hostRecord.dockerShutdownState -eq 'stopped'
                    if ($hostRecord.dockerShutdownState -eq 'unverified') { throw 'Could not verify the local Docker Linux engine state after shutdown' }
                    if ($hostRecord.dockerShutdownState -eq 'ready') { throw 'Docker Linux API still returned ready after shutdown' }
                }
                else { $hostRecord.dockerEngineStopped = $false }
            }
        }
    } catch {
        $hostRecord.cleanupError = $_.Exception.Message
        $status = 1
    } finally {
        try {
            $null = Measure-W2Host 'post-teardown'
        } catch {
            $hostRecord.postTeardownSampleError = $_.Exception.Message
            $status = 1
        }
        try {
            $hostRecord.exitCode = $status
            $hostRecord.completedUtc = [DateTime]::UtcNow.ToString('o')
            $hostRecord | ConvertTo-Json -Depth 7 | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $run 'host.json')
        } finally { if ($heavy) { $heavy.Dispose() } }
    }
}
exit $status
