param(
    [string]$Base,
    [switch]$Committed
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$modelCheckArgs = @("--repo", $repoRoot)
if ($Base) { $modelCheckArgs += @("--base", $Base) }
if ($Committed) { $modelCheckArgs += "--committed" }
& python -B (Join-Path $PSScriptRoot "check_tla_models.py") @modelCheckArgs
if ($LASTEXITCODE -ne 0) { throw "TLA+ model synchronization failed with exit code $LASTEXITCODE" }

$modelsDir = Join-Path $repoRoot "formal\models"
$cacheDir = Join-Path $repoRoot ".cache"
$cachedJar = Join-Path $cacheDir "tla2tools.jar"
$localPluginJar = Join-Path $repoRoot ".agents\plugins\pstack\.tools\tla2tools.jar"
$downloadUrl = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"

$tlaJar = $null
if ($env:TLA2TOOLS -and (Test-Path $env:TLA2TOOLS)) {
    $tlaJar = $env:TLA2TOOLS
} elseif (Test-Path $localPluginJar) {
    $tlaJar = $localPluginJar
} elseif (Test-Path $cachedJar) {
    $tlaJar = $cachedJar
} else {
    New-Item -ItemType Directory -Force -Path $cacheDir | Out-Null
    Invoke-WebRequest -Uri $downloadUrl -OutFile $cachedJar -UseBasicParsing
    $tlaJar = $cachedJar
}

$javaCmd = if ($env:JAVA -and (Test-Path $env:JAVA)) {
    $env:JAVA
} elseif ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) {
    Join-Path $env:JAVA_HOME "bin\java.exe"
} else {
    "java"
}

$models = @(Get-ChildItem -LiteralPath $modelsDir -Filter "*.cfg" -File | Sort-Object Name | ForEach-Object { $_.BaseName })
if ($models.Count -eq 0) { throw "No TLA+ model configurations in $modelsDir" }
$outputRoot = if ($env:MALL_VERIFY_BUILD_ROOT) { $env:MALL_VERIFY_BUILD_ROOT } else { $repoRoot }
$scratch = (New-Item -ItemType Directory -Force -Path (Join-Path $outputRoot 'target\tlc')).FullName

Push-Location $modelsDir
try {
    foreach ($model in $models) {
        $metaDir = Join-Path $scratch ($model + "-" + [System.Guid]::NewGuid().ToString("N"))
        New-Item -ItemType Directory -Force -Path $metaDir | Out-Null
        try {
            Write-Output "Verifying TLA+ model: $model"
            & $javaCmd -XX:+UseParallelGC -cp $tlaJar tlc2.TLC -workers auto -cleanup -metadir $metaDir -config "$model.cfg" "$model.tla"
            if ($LASTEXITCODE -ne 0) {
                throw "TLC failed on model $model with exit code $LASTEXITCODE"
            }
        } finally {
            if (Test-Path -LiteralPath $metaDir) {
                $resolved = (Resolve-Path -LiteralPath $metaDir).Path
                if ((Split-Path -Parent $resolved) -ne $scratch) { throw "Unexpected TLC path: $resolved" }
                Remove-Item -LiteralPath $resolved -Recurse -Force
            }
        }
    }
} finally {
    Pop-Location
}
