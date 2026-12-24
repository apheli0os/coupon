param(
    [switch]$WithContainers
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot

Push-Location $repoRoot
try {
    & python -B scripts/check_project_content.py
    if ($LASTEXITCODE -ne 0) { throw "Project content check failed" }
    & python -B -m unittest scripts.test_project_content
    if ($LASTEXITCODE -ne 0) { throw "Project content tests failed" }
    & python -B -m unittest scripts.test_container_boundary
    if ($LASTEXITCODE -ne 0) { throw "Container test isolation checks failed" }
    if ($WithContainers) {
        Write-Output "[1/3] Running Maven tests, integration tests, Checkstyle, and SpotBugs..."
        & mvn -B verify checkstyle:check spotbugs:check
    } else {
        Write-Output "[1/3] Running Maven unit tests, IT compile check, Checkstyle, and SpotBugs..."
        & mvn -B test checkstyle:check spotbugs:check
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Maven verification failed with exit code $LASTEXITCODE"
    }

    Write-Output "[2/3] Running formal TLA+ verification..."
    & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify-tla.ps1")
    if ($LASTEXITCODE -ne 0) {
        throw "TLA+ verification failed with exit code $LASTEXITCODE"
    }

    Write-Output "[3/3] Checking benchmark isolation, accounting, frontend types and build..."
    & python -B -m unittest discover -s perf/experiments
    if ($LASTEXITCODE -ne 0) { throw "Coupon experiment report tests failed" }
    & python -B -m unittest discover -s perf -p test_verify.py
    if ($LASTEXITCODE -ne 0) { throw "Inventory accounting tests failed" }
    & python -B -m unittest scripts.test_refund_coupon_recovery scripts.test_refund_coupon_registry
    if ($LASTEXITCODE -ne 0) { throw "Refund coupon recovery and registry tests failed" }
    & python -B -m unittest scripts.test_check_diff_coverage scripts.test_check_tla_models scripts.test_verify_changed
    if ($LASTEXITCODE -ne 0) { throw "CI coverage and TLA+ gate tests failed" }
    & python -B -m unittest discover -s .github/scripts -p test_high_risk_gate.py
    if ($LASTEXITCODE -ne 0) { throw "High-risk approval gate tests failed" }
    & python -B sql/migration-v7-test.py
    if ($LASTEXITCODE -ne 0) { throw "Existing database upgrade contract failed" }
    & python -B sql/migration-v8-test.py
    if ($LASTEXITCODE -ne 0) { throw "Reconciliation index upgrade contract failed" }
    & python -B sql/migration-v10-test.py
    if ($LASTEXITCODE -ne 0) { throw "Migration V10 contract failed" }
    & python -B sql/migration-v11-test.py
    if ($LASTEXITCODE -ne 0) { throw "Migration V11 contract failed" }
    & python -B sql/migration-v12-test.py
    if ($LASTEXITCODE -ne 0) { throw "Migration V12 contract failed" }
    & (Join-Path $repoRoot "perf/shards/verify-reconciliation-flyway-report.test.ps1")
    $benchmarkTests = Get-ChildItem -LiteralPath (Join-Path $repoRoot 'perf/chain') -Filter '*.test.cjs' -File | ForEach-Object FullName
    & node --test $benchmarkTests
    if ($LASTEXITCODE -ne 0) {
        throw "Benchmark accounting tests failed with exit code $LASTEXITCODE"
    }
    & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repoRoot "perf/chain/environment.test.ps1")
    if ($LASTEXITCODE -ne 0) {
        throw "Benchmark environment isolation tests failed with exit code $LASTEXITCODE"
    }
    $webDir = Join-Path $repoRoot "web"
    Push-Location $webDir
    try {
        if (-not (Test-Path (Join-Path $webDir "node_modules"))) {
            & npm ci
            if ($LASTEXITCODE -ne 0) {
                throw "npm ci failed with exit code $LASTEXITCODE"
            }
        }
        & npm run build
        if ($LASTEXITCODE -ne 0) {
            throw "Frontend build failed with exit code $LASTEXITCODE"
        }
    } finally {
        Pop-Location
    }

    Write-Output "All local verification gates passed."
} finally {
    Pop-Location
}
