const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { join } = require('node:path');
const test = require('node:test');

test('only valid supplied load contributes to the raw throughput plateau', t => {
  const script = `
$ErrorActionPreference='Stop'
$ast=[Management.Automation.Language.Parser]::ParseFile($env:RAW_LADDER_SCRIPT,[ref]$null,[ref]$null)
$loop=$ast.Find({param($node) $node -is [Management.Automation.Language.ForEachStatementAst] -and $node.Condition.Extent.Text -ceq '$ladder'},$true)
if (!$loop) { throw 'Missing raw ladder' }
$run=[scriptblock]::Create($loop.Extent.Text)
$Mode='raw'
$Seconds=1
$ladder=300,400,500
function Invoke-Stage([int]$Requests,[int]$Duration,[string]$Label) {
  $classes=@{accepted=$Requests}
  $outcomes=@{accepted=$Requests}
  $launched=$Requests
  if ($Requests -eq 500 -and $case -notin 'healthy','activity_enabled','activity_rejection') {
    $classes.accepted=50
    $outcomes.accepted=50
    if ($case -eq 'inflight') { $outcomes.client_skipped=450; $launched=50 }
    else {
      $kind = if ($case -in 'accounting','window') { 'client_unsent_before_connect' } else { $case }
      $classes[$kind]=450
      $outcomes.transport_timeout=450
    }
  }
  $report.stages+=@{result=[pscustomobject]@{
    launched=$launched;measurement_complete=$true;accounting_passed=($Requests -ne 500 -or $case -ne 'accounting')
    receipt_audit=@{complete=$true;passed=$true;matched=$classes.accepted}
    buy_response_classes=[pscustomobject]$classes;outcomes=[pscustomobject]$outcomes
    gateway_rejections=@{backlog=0;concurrency=0};receipt_backlog_rejections=0
    activity_admission=@{enabled=[int]($case -eq 'activity_enabled' -and $Requests -eq 500);
      rejected=@{full=[int]($case -eq 'activity_rejection' -and $Requests -eq 500);timeout=0;interrupted=0}}
    committed_window=@{within_cutoff_tolerance=($Requests -ne 500 -or $case -ne 'window');rate_lower_rps=49.8;rate_upper_rps=50}
  }}
}
$results=@{}
foreach ($case in 'healthy','inflight','client_unsent_port_exhausted','client_unsent_before_connect','client_unsent_future','accounting','window','activity_enabled','activity_rejection') {
  $report=@{stages=@();ladder_stop='configured_ceiling'}
  $plateau=0
  $previousWindow=$null
  try { . $run } catch { if ($case -notin 'accounting','window','activity_enabled','activity_rejection') { throw } }
  $results[$case]=@{stop=$report.ladder_stop;classes=$report.client_unsent_classes;stages=$report.stages.Count}
}
$results | ConvertTo-Json -Depth 4 -Compress
`;
  const shell = process.platform === 'win32' ? 'powershell.exe' : 'pwsh';
  const child = spawnSync(shell, ['-NoProfile', '-NonInteractive', '-EncodedCommand', Buffer.from(script, 'utf16le').toString('base64')], {
    encoding: 'utf8', windowsHide: true, env: { ...process.env, RAW_LADDER_SCRIPT: join(__dirname, 'run-drill.ps1') },
  });
  if (child.error?.code === 'ENOENT' && !process.env.GITHUB_ACTIONS) return t.skip('PowerShell unavailable for the raw drill');
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  const results = JSON.parse(child.stdout);
  for (const result of Object.values(results)) assert.equal(result.stages, 3);
  assert.equal(results.healthy.stop, 'two_stages_without_commit_growth');
  assert.equal(results.inflight.stop, 'client_inflight_ceiling');
  assert.equal(results.client_unsent_port_exhausted.stop, 'client_socket_exhaustion');
  for (const kind of ['client_unsent_before_connect', 'client_unsent_future']) {
    assert.equal(results[kind].stop, 'client_requests_not_sent');
    assert.deepEqual(results[kind].classes, [kind]);
  }
  assert.equal(results.accounting.stop, 'unverified_accounting');
  assert.equal(results.window.stop, 'missing_window_measurement');
  assert.equal(results.activity_enabled.stop, 'admission_controls_not_verified');
  assert.equal(results.activity_rejection.stop, 'admission_controls_not_verified');
});
