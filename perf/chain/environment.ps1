param([Parameter(Mandatory)][ValidateSet('up','down','monitor')][string]$Action, [guid]$RunId = [guid]::Empty)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$state = & (Join-Path $PSScriptRoot 'state-path.ps1')
$secretFile = Join-Path $state 'local.env'
$project = 'mall-chain-bench'
$compose = Join-Path $PSScriptRoot 'compose.yml'
$files = @('-f',$compose)
if ($env:BENCH_SMALL_MIXED -eq '1') { $files += @('-f',(Join-Path $PSScriptRoot 'compose-mixed.yml')) }

function Invoke-Docker([string[]]$Options) {
    & docker @Options
    if ($LASTEXITCODE -ne 0) { throw "Docker exited with $LASTEXITCODE" }
}

$env:BENCH_GRAFANA_PASSWORD = [guid]::NewGuid().ToString('N')
if ($Action -eq 'monitor') {
    if (!(Test-Path -LiteralPath $secretFile)) { throw 'Start the isolated environment first' }
    $argsCompose = @('compose','--env-file',$secretFile,'-p',$project) + $files + @('--profile','monitoring')
    Invoke-Docker ($argsCompose + @('create','prometheus','grafana'))
    Invoke-Docker @('cp',(Join-Path $PSScriptRoot 'prometheus.yml'),"${project}-prometheus-1:/etc/prometheus/chain.yml")
    $monitor = Join-Path $repo 'monitoring/grafana'
    Invoke-Docker @('cp',(Join-Path $monitor 'provisioning/.'),"${project}-grafana-1:/etc/grafana/provisioning")
    Invoke-Docker @('cp',(Join-Path $monitor 'dashboards'),"${project}-grafana-1:/var/lib/grafana/dashboards")
    Invoke-Docker ($argsCompose + @('start','prometheus','grafana'))
    return
}
if ($Action -eq 'down') {
    if (!(Test-Path -LiteralPath $secretFile)) { throw 'No benchmark state for this checkout' }
    if ($RunId -ne [guid]::Empty -and (Get-Content -LiteralPath $secretFile) -notcontains "BENCH_RUN_ID=$RunId") { return }
    & (Join-Path $PSScriptRoot 'stop-apps.ps1')
    Invoke-Docker (@('compose','--env-file',$secretFile,'-p',$project) + $files + @('--profile','monitoring','down','-v'))
    Remove-Item -LiteralPath $secretFile
    return
}
if (Test-Path -LiteralPath $secretFile) { throw 'An isolated benchmark already exists. Use down before a new run.' }
$existing = Invoke-Docker @('ps','-aq','--filter',"label=com.docker.compose.project=$project")
if ($existing) { throw 'This Docker project already exists' }
New-Item -ItemType Directory -Force $state | Out-Null
function New-Secret {
    return ([guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N'))
}
$settings = @("BENCH_RUN_ID=$RunId", "BENCH_DB_PASSWORD=$(New-Secret)", "BENCH_JWT_SECRET=$(New-Secret)", "BENCH_INTERNAL_KEY=$(New-Secret)")
$stream = [IO.File]::Open($secretFile, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
try {
    $bytes = [Text.Encoding]::ASCII.GetBytes(($settings -join [Environment]::NewLine) + [Environment]::NewLine)
    $stream.Write($bytes, 0, $bytes.Length)
} finally {
    $stream.Dispose()
}
Invoke-Docker (@('compose','--env-file',$secretFile,'-p',$project) + $files + @('up','-d'))
$mysql = "$project-mysql-1"
$env:MYSQL_PWD = (ConvertFrom-StringData (Get-Content -Raw -LiteralPath $secretFile))['BENCH_DB_PASSWORD']
$ready = $false
for ($i=0; $i -lt 90; $i++) {
    if ($env:BENCH_FREE_GIB -and [double](node -p "require('node:os').freemem()/1024**3") -lt [double]$env:BENCH_FREE_GIB) {
        throw 'Host RAM reserve reached during database startup'
    }
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    docker exec -e MYSQL_PWD $mysql mysql -uroot '--host=127.0.0.1' -e status 2>$null | Out-Null
    $ErrorActionPreference = $previousPreference
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 1
}
if (!$ready) { throw 'MySQL readiness timed out' }
Invoke-Docker @('cp',(Join-Path $repo 'sql/init.sql'),"${mysql}:/tmp/mall-schema.sql")
Invoke-Docker @('exec','-e','MYSQL_PWD',$mysql,'sh','-c','exec mysql -uroot --default-character-set=utf8mb4 < /tmp/mall-schema.sql')
& (Join-Path $PSScriptRoot 'start-apps.ps1')
