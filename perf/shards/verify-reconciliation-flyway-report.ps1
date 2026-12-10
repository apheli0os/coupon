param(
    [Parameter(Mandatory)][string]$RepoRoot,
    [Parameter(Mandatory)][ValidatePattern('^[a-f0-9]{32}$')][string]$RunId
)

$ErrorActionPreference = 'Stop'
$testClass = 'com.mall.order.drill.ReconciliationIndexFlywayTest'
$reportClass = "${testClass}($RunId)"
$file = Join-Path $RepoRoot "mall-order-service/target/surefire-reports/TEST-$testClass-$RunId.xml"
if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw 'Missing Flyway Surefire report for this run' }

$report = [System.Xml.XmlDocument]::new()
$report.XmlResolver = $null
$report.Load($file)
$suite = $report.SelectSingleNode('/testsuite')
if ($null -eq $suite -or $suite.GetAttribute('name') -cne $reportClass) {
    throw 'Unexpected Flyway Surefire suite for this run'
}

$required = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
[void]$required.Add('orderFlywayUpgradesHistoricalData')
[void]$required.Add('couponFlywayUpgradesHistoricalData')
[void]$required.Add('orderFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail')
[void]$required.Add('couponFlywayRejectsDriftAndReusesAnExplicitPrimaryKeyTail')
$cases = $suite.SelectNodes('testcase')
if ($suite.GetAttribute('tests') -cne [string]$cases.Count -or $cases.Count -lt $required.Count -or
    $suite.GetAttribute('skipped') -cne '0' -or $suite.GetAttribute('failures') -cne '0' -or $suite.GetAttribute('errors') -cne '0') {
    throw 'Expected four Flyway migration tests with zero skips, failures, or errors'
}

$seen = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
foreach ($case in $cases) {
    $name = $case.GetAttribute('name')
    if ($case.GetAttribute('classname') -cne $reportClass -or !$name -or !$seen.Add($name)) {
        throw 'Unexpected or duplicate Flyway migration test case'
    }
    if ($case.SelectSingleNode('skipped|failure|error|flakyFailure|flakyError|rerunFailure|rerunError')) {
        throw 'Flyway migration test case was skipped, failed, or retried after a failure'
    }
    [void]$required.Remove($name)
}
if ($required.Count) { throw 'Missing a required Flyway migration test case' }
