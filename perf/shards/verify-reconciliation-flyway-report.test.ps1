$ErrorActionPreference = 'Stop'
$validator = Join-Path $PSScriptRoot 'verify-reconciliation-flyway-report.ps1'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$runId = [guid]::NewGuid().ToString('N')
$staleId = [guid]::NewGuid().ToString('N')
$scratch = Join-Path $root "target/flyway-report-test-$runId"
$reports = Join-Path $scratch 'mall-order-service/target/surefire-reports'
$testClass = 'com.mall.order.drill.ReconciliationIndexFlywayTest'
$cases = @(
    'orderFlywayUpgradesHistoricalData',
    'couponFlywayUpgradesHistoricalData',
    'orderFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail',
    'couponFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail'
)

function New-Report([string]$Suffix) {
    $name = "${testClass}($Suffix)"
    $elements = ($cases | ForEach-Object { "<testcase name='$_' classname='$name'></testcase>" }) -join ''
    "<testsuite name='$name' tests='4' skipped='0' errors='0' failures='0'>$elements</testsuite>"
}

function Assert-Rejected([string]$Label, [string]$Expected) {
    try { & $validator -RepoRoot $scratch -RunId $runId }
    catch {
        if ($_.Exception.Message -notlike $Expected) { throw }
        return
    }
    throw "Flyway validation accepted $Label"
}

[void][IO.Directory]::CreateDirectory($reports)
try {
    $current = Join-Path $reports "TEST-$testClass-$runId.xml"
    $stale = New-Report $staleId
    [IO.File]::WriteAllText((Join-Path $reports "TEST-$testClass-$staleId.xml"), $stale)
    Assert-Rejected 'a previous run' '*Missing*'
    [IO.File]::WriteAllText($current, $stale)
    Assert-Rejected 'a stale report with the current filename' '*Unexpected Flyway Surefire suite*'

    $valid = New-Report $runId
    [IO.File]::WriteAllText($current, $valid)
    & $validator -RepoRoot $scratch -RunId $runId
    $extraCase = "<testcase name='additionalMigrationCase' classname='${testClass}($runId)'/>"
    $expanded = $valid.Replace("tests='4'", "tests='5'").Replace('</testsuite>', "$extraCase</testsuite>")
    [IO.File]::WriteAllText($current, $expanded)
    & $validator -RepoRoot $scratch -RunId $runId

    $changes = @(
        @{ label='a partial suite'; from="tests='4'"; to="tests='3'"; error='*Expected four*' },
        @{ label='a skipped suite'; from="skipped='0'"; to="skipped='4'"; error='*zero skips*' },
        @{ label='a failed suite'; from="failures='0'"; to="failures='1'"; error='*zero skips*' },
        @{ label='a suite with errors'; from="errors='0'"; to="errors='1'"; error='*zero skips*' },
        @{ label='two order cases in place of an order and coupon case'; from=$cases[1]; to=$cases[0]; error='*duplicate*' },
        @{ label='an unrelated replacement for a required case'; from=$cases[3]; to='unexpected'; error='*Missing a required*' },
        @{ label='a case from another class'; from="classname='${testClass}($runId)'"; to="classname='other'"; error='*Unexpected*' },
        @{ label='a hidden skip'; from='</testcase>'; to='<skipped/></testcase>'; error='*was skipped*' },
        @{ label='a hidden failure'; from='</testcase>'; to='<failure/></testcase>'; error='*failed*' },
        @{ label='a hidden error'; from='</testcase>'; to='<error/></testcase>'; error='*failed*' },
        @{ label='a retry after failure'; from='</testcase>'; to='<flakyFailure/></testcase>'; error='*retried*' }
    )
    foreach ($change in $changes) {
        [IO.File]::WriteAllText($current, $valid.Replace($change.from, $change.to))
        Assert-Rejected $change.label $change.error
    }
    $missingCase = "<testcase name='$($cases[0])' classname='${testClass}($runId)'></testcase>"
    [IO.File]::WriteAllText($current, $valid.Replace($missingCase, ''))
    Assert-Rejected 'a missing case with four tests in the summary' '*Expected four*'
    Write-Output 'Flyway Surefire report checks passed'
} finally {
    $actual = (Resolve-Path -LiteralPath $scratch).Path
    if ($actual -eq $scratch) { Remove-Item -LiteralPath $actual -Recurse -Force }
}
