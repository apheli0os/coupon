const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { resolve } = require('node:path');
const { test } = require('node:test');

function runFixture(body, env = {}) {
  const script = String.raw`
$ErrorActionPreference = 'Stop'
. (Resolve-Path 'perf/chain/heavy-host.ps1')
function Get-ScriptAst([string]$Name) {
    $errors = $null
    $ast = [Management.Automation.Language.Parser]::ParseFile((Resolve-Path "perf/chain/$Name"),[ref]$null,[ref]$errors)
    if ($errors) { throw $errors }
    return $ast
}
function Assert-Equal($Actual, $Expected) {
    if ($Actual -ne $Expected) { throw "Expected $Expected, observed $Actual" }
}
function Assert-Failure([scriptblock]$Action, [string]$Message) {
    try { & $Action } catch {
        if ($_.Exception.Message -like $Message) { return }
        throw
    }
    throw "Expected failure: $Message"
}
function docker { throw 'The fixture must never invoke Docker' }
` + body;
  const child = spawnSync('powershell.exe', [
    '-NoProfile', '-NonInteractive', '-EncodedCommand', Buffer.from(script, 'utf16le').toString('base64')
  ], { cwd: resolve(__dirname, '../..'), env: { ...process.env, ...env }, encoding: 'utf8', windowsHide: true, timeout: 30000 });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stdout + child.stderr);
}

const windows = { skip: process.platform !== 'win32' };

test('Docker startup observes residual processes and applies the state-specific RAM and SSD guards', windows, () => {
  runFixture(String.raw`
$ast = Get-ScriptAst 'seckill-ha.ps1'
$names = 'Get-W2RequiredRamGiB','Resolve-W2DockerState','Select-W2DockerStartupAction','Start-W2DockerWhenStopped'
foreach ($definition in $ast.FindAll({param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -in $names},$true)) {
    Invoke-Expression $definition.Extent.Text
}
$unreachable = @{ timedOut = $false; exitCode = 1; stdout = '' }
Assert-Equal (Resolve-W2DockerState $unreachable $false 2) 'unverified'
Assert-Equal (Resolve-W2DockerState $unreachable $true 0) 'unverified'
Assert-Equal (Resolve-W2DockerState $unreachable $false 0) 'stopped'
Assert-Equal (Select-W2DockerStartupAction 'unverified' $false $false $false) 'wait'
Assert-Equal (Select-W2DockerStartupAction 'stopped' $true $false $false) 'wait'
Assert-Equal (Select-W2DockerStartupAction 'stopped' $true $true $false) 'launch-desktop'
Assert-Equal (Get-W2RequiredRamGiB 'ready') 10.0
Assert-Equal (Get-W2RequiredRamGiB 'stopped') 12.5
Assert-Equal (Get-W2RequiredRamGiB 'stopped' 5.0) 13.0

function Get-W2DockerObservation { return $script:probes.Dequeue() }
function Assert-W2Headroom([double]$Floor, [string]$Phase, [switch]$RequireIdleDisk) {
    if ($script:sample.ramGiB -lt $Floor) { throw "Mock RAM below $Floor GiB" }
    if ($RequireIdleDisk -and -not (Test-DiskIdleGuard $script:sample)) { throw 'Mock SSD saturation' }
}
function Start-Sleep([int]$Seconds) {}
function Start-W2Process {
    $script:starts++
    return [pscustomobject]@{ Id = 3; HasExited = $false }
}
function Finish-W2DesktopCommand($Process, [int]$TimeoutMs) { $script:finishes++ }
function Set-Probes([string[]]$States) {
    $script:probes.Clear()
    foreach ($probe in $States) { $script:probes.Enqueue($probe) }
}
$script:starts = 0
$script:finishes = 0
$script:ownedDesktop = $false
$runtimeFloor = 4.5
$script:probes = [Collections.Generic.Queue[string]]::new()
$script:sample = @{ ramGiB = 10.0; diskPct = 15; diskReadMBs = 10; diskWriteMBs = 12; diskQueue = 0 }
$hostRecord = [ordered]@{}
Set-Probes @('unverified','ready')
Assert-Equal (Start-W2DockerWhenStopped) 'ready'
Assert-Equal $hostRecord.dockerInitialState 'unverified'
Assert-Equal $script:ownedDesktop $false

Set-Probes @('unverified','stopped')
Assert-Failure { Start-W2DockerWhenStopped } 'Mock RAM below 12.5 GiB'
Assert-Equal $script:starts 0
$script:sample.ramGiB = 12.5
$script:sample.diskQueue = 4
Set-Probes @('stopped')
Assert-Failure { Start-W2DockerWhenStopped } 'Mock SSD saturation'
Assert-Equal $script:starts 0
$script:sample.diskQueue = 0
$hostRecord = [ordered]@{}
Set-Probes @('unverified','stopped','unverified','ready')
Assert-Equal (Start-W2DockerWhenStopped) 'ready'
Assert-Equal $hostRecord.dockerStateAtStartRequest 'stopped'
Assert-Equal $script:ownedDesktop $true
Assert-Equal $script:starts 1
Assert-Equal $script:finishes 1
`);
});

test('shutdown leaves reused and kept sessions running and gives an owned Desktop a 65 s stop wait', windows, () => {
  runFixture(String.raw`
$ast = Get-ScriptAst 'seckill-ha.ps1'
$names = 'Test-W2ShouldStopDocker','Finish-W2DesktopCommand'
foreach ($definition in $ast.FindAll({param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -in $names},$true)) {
    Invoke-Expression $definition.Extent.Text
}
Assert-Equal (Test-W2ShouldStopDocker $false $false) $false
Assert-Equal (Test-W2ShouldStopDocker $true $true) $false
Assert-Equal (Test-W2ShouldStopDocker $false $true) $false
Assert-Equal (Test-W2ShouldStopDocker $true $false) $true
if ($ast.ParamBlock.Parameters.Name.VariablePath.UserPath -notcontains 'KeepDocker') { throw 'Missing KeepDocker parameter' }
$stopWait = $ast.Find({param($node) $node -is [Management.Automation.Language.CommandAst] -and
    $node.GetCommandName() -eq 'Finish-W2DesktopCommand' -and $node.CommandElements[1].Extent.Text -ceq '$shutdown'}, $true)
$limit = [int]$stopWait.CommandElements[2].Value
Assert-Equal $limit 65000
$hostRecord = @{ steps = @(@{ name = 'docker-stop' }) }
$process = [pscustomobject]@{ ExitCode = 0; Timeout = 0; Disposed = $false }
$process | Add-Member ScriptMethod WaitForExit { param($Limit) $this.Timeout = $Limit; return $true }
$process | Add-Member ScriptMethod Dispose { $this.Disposed = $true }
Finish-W2DesktopCommand $process $limit
Assert-Equal $process.Timeout 65000
Assert-Equal $process.Disposed $true
Assert-Equal $hostRecord.steps[0].timedOut $false
Assert-Equal $hostRecord.steps[0].exitCode 0
`);
});

test('disk telemetry measures physical I/O and refuses saturated or missing samples', windows, () => {
  runFixture(String.raw`
function Get-CimInstance([string]$ClassName, [string]$Filter) {
    if ($ClassName -eq 'Win32_OperatingSystem') { return @{ FreePhysicalMemory = 12 * 1MB } }
    Assert-Equal $ClassName 'Win32_PerfFormattedData_PerfDisk_PhysicalDisk'
    Assert-Equal $Filter "Name = '_Total'"
    return [pscustomobject]@{ DiskReadBytesPersec = 200000000; DiskWriteBytesPersec = 300000000
        PercentDiskTime = 90; CurrentDiskQueueLength = 3 }
}
$point = Measure-HeavyHost (Get-Location).Path 'preflight'
Assert-Equal $point.ramGiB 12
Assert-Equal $point.diskReadMBs 200
Assert-Equal $point.diskWriteMBs 300
Assert-Equal $point.diskPct 90
Assert-Equal $point.diskQueue 3
Assert-Equal (Test-DiskIdleGuard $point) $false
$point.diskPct = 89
Assert-Equal (Test-DiskIdleGuard $point) $true
$point.diskPct = 90
$point.diskWriteMBs = 299
Assert-Equal (Test-DiskIdleGuard $point) $true
$point.diskQueue = 4
Assert-Equal (Test-DiskIdleGuard $point) $false
$point.diskQueue = $null
Assert-Equal (Test-DiskIdleGuard $point) $false
`);
});

test('both runners acquire sol-heavy.lock and the training wait has a deadline and cancel file', windows, () => {
  runFixture(String.raw`
foreach ($name in 'seckill-ha.ps1','run-drill.ps1') {
    $ast = Get-ScriptAst $name
    $usesSharedLock = $ast.Find({param($node) $node -is [Management.Automation.Language.CommandAst] -and
        $node.GetCommandName() -eq 'Enter-HeavyHostLock'}, $true)
    if (!$usesSharedLock) { throw "$name does not use the shared lock" }
}
$root = (Get-Location).Path
Assert-Equal (Get-HeavyHostLockPath $root) (Join-Path $root 'target/scheme-a-ha-review/sol-heavy.lock')
$ast = Get-ScriptAst 'run-drill.ps1'
$definition = $ast.Find({param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and
    $node.Name -eq 'Wait-TrainingHeadroom'}, $true)
Invoke-Expression $definition.Extent.Text
$stopAtFreeGiB = 5.25
$reserveAtStart = 3.5
$HeadroomWaitMinutes = 20
function Start-Sleep([int]$Seconds) {}
function Measure-DrillHost([string]$Phase) { throw 'Cancelled waits must exit before the next sample' }
Assert-Failure { Wait-TrainingHeadroom ([datetime]::UtcNow.AddMilliseconds(-1)) } '*deadline exceeded'
$CancelFile = [IO.Path]::GetTempFileName()
try {
    Assert-Failure { Wait-TrainingHeadroom } '*cancelled by*'
    Assert-Failure { Enter-HeavyHostLock $root ([datetime]::UtcNow.AddMinutes(1)) $CancelFile } '*cancelled by*'
} finally { Remove-Item -LiteralPath $CancelFile }
$CancelFile = ''
function Measure-DrillHost([string]$Phase) {
    $script:measurements++
    @{ ramGiB = 12; diskGiB = @{ C = 8 }; diskPct = 90; diskReadMBs = 300; diskWriteMBs = 400; diskQueue = 3 }
}
$script:measurements = 0
Assert-Failure { Wait-TrainingHeadroom } 'Physical disk is saturated*'
Assert-Equal $script:measurements 1
`);
});

test('the shared host lock excludes a waiting runner until it is released', windows, () => {
  const root = mkdtempSync(resolve(tmpdir(), 'mall-heavy-lock-'));
  try {
    runFixture(String.raw`
$root = $env:MALL_HEAVY_LOCK_FIXTURE
$first = Enter-HeavyHostLock $root ([datetime]::UtcNow.AddSeconds(5))
function Start-Sleep([int]$Seconds) { throw 'Fixture observed lock contention' }
try {
    Assert-Failure { Enter-HeavyHostLock $root ([datetime]::UtcNow.AddSeconds(5)) } 'Fixture observed lock contention'
} finally { $first.Dispose() }
$next = Enter-HeavyHostLock $root ([datetime]::UtcNow.AddSeconds(5))
$next.Dispose()
`, { MALL_HEAVY_LOCK_FIXTURE: root });
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
