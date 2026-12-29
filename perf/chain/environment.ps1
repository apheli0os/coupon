param([Parameter(Mandatory)][ValidateSet('up','down','monitor')][string]$Action, [guid]$RunId = [guid]::Empty)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$state = & (Join-Path $PSScriptRoot 'state-path.ps1')
$secretFile = Join-Path $state 'local.env'
. (Join-Path $PSScriptRoot 'chain-ports.ps1')
$null = Get-ChainPortMap
$project = 'mall-chain-bench'
$compose = Join-Path $PSScriptRoot 'compose.yml'
$compact = Join-Path $PSScriptRoot 'compose-mixed.yml'
$ownedNetwork = Join-Path $PSScriptRoot 'compose-network.yml'
$files = @('-f',$compose)
if ($env:BENCH_SMALL_MIXED -eq '1') { $files += @('-f',$compact) }
$windowsHost = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
$projectLabel = 'com.docker.compose.project'
$ownerLabel = 'io.mall.chain.owner'
$runLabel = 'io.mall.chain.run'

function Invoke-Docker([string[]]$Options) {
    & docker @Options
    if ($LASTEXITCODE -ne 0) { throw "Docker exited with $LASTEXITCODE" }
}

function Get-PathIdentity([string]$Path) {
    if (!$Path -or ![IO.Path]::IsPathRooted($Path)) { return '' }
    try { $full = [IO.Path]::GetFullPath($Path).TrimEnd([IO.Path]::DirectorySeparatorChar,[IO.Path]::AltDirectorySeparatorChar) }
    catch [Management.Automation.MethodInvocationException] { return '' }
    if ($windowsHost) { return $full.ToUpperInvariant() }
    return $full
}

$checkout = Get-PathIdentity $PSScriptRoot
$mainFile = Get-PathIdentity $compose
$compactFile = Get-PathIdentity $compact
$sha = [Security.Cryptography.SHA256]::Create()
try {
    $owner = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($checkout))).Replace('-','').ToLowerInvariant()
} finally { $sha.Dispose() }

function Test-ComposeCheckout($Labels) {
    $directory = $Labels.'com.docker.compose.project.working_dir'
    $configs = $Labels.'com.docker.compose.project.config_files'
    if (!$directory -and !$configs) { return $false }
    if ($directory -and (Get-PathIdentity $directory) -cne $checkout) { return $false }
    if (!$configs) { return $true }
    if ((Get-PathIdentity $configs) -ceq $mainFile) { return $true }
    $inputs = @($configs -split ',' | ForEach-Object { Get-PathIdentity $_ })
    return $inputs.Count -eq 2 -and $inputs[0] -ceq $mainFile -and $inputs[1] -ceq $compactFile
}

function Get-ProjectContainers {
    $ids = @(Invoke-Docker @('ps','-aq','--filter',"label=$projectLabel=$project") | Where-Object { $_ })
    if (!$ids.Count) { return }
    foreach ($id in $ids) {
        if ($id -cnotmatch '^[a-f0-9]{12,64}$') { throw 'Invalid benchmark container identifier' }
    }
    $records = @(Invoke-Docker (@('container','inspect','--format','{{.Id}}|{{json .Config.Labels}}') + $ids))
    if ($records.Count -ne $ids.Count) { throw 'Cannot verify every benchmark container' }
    foreach ($record in $records) {
        $id,$labels = $record -split '\|',2
        if ($id -cnotmatch '^[a-f0-9]{64}$' -or !$labels) { throw 'Invalid benchmark container inspection' }
        [pscustomobject]@{ Id=$id; Labels=$labels | ConvertFrom-Json }
    }
}

function Get-ProjectNetwork {
    $name = "${project}_default"
    $rows = @(Invoke-Docker @('network','ls','--filter',"name=$name",'--format','{{.ID}}|{{.Name}}') |
        Where-Object { $_ -cmatch ('^[a-f0-9]{12,64}\|' + [regex]::Escape($name) + '$') })
    if ($rows.Count -gt 1) { throw 'Ambiguous benchmark network' }
    if ($rows.Count -eq 1) {
        $id = ($rows[0] -split '\|',2)[0]
        Invoke-Docker @('network','inspect','--format','{{json .}}',$id) | ConvertFrom-Json
    }
}

function Assert-ProjectOwner($Containers, $Network, [string]$Token, [string]$DatabasePassword) {
    $legacy = @()
    foreach ($container in $Containers) {
        $labels = $container.Labels
        if ($labels.$projectLabel -cne $project) { throw 'Unexpected Compose project label' }
        if ($labels.$ownerLabel -or $labels.$runLabel) {
            if ($labels.$ownerLabel -cne $owner -or $labels.$runLabel -cne $Token) { throw 'Benchmark containers belong to another checkout or run' }
        } else {
            if (!(Test-ComposeCheckout $labels)) { throw 'Cannot verify the checkout of legacy benchmark containers' }
            $legacy += $container
        }
    }
    if ($legacy.Count) {
        $database = @($Containers | Where-Object { $_.Labels.'com.docker.compose.service' -ceq 'mysql' })
        if ($database.Count -ne 1 -or !$DatabasePassword) { throw 'Cannot verify the run of legacy benchmark containers' }
        $databaseEnv = Invoke-Docker @('container','inspect','--format','{{json .Config.Env}}',$database[0].Id) | ConvertFrom-Json
        if ($databaseEnv -cnotcontains "MYSQL_ROOT_PASSWORD=$DatabasePassword") { throw 'Legacy benchmark state does not match its database' }
    }
    if ($Network) {
        $labels = $Network.Labels
        if ($labels.$projectLabel -cne $project -or $labels.'com.docker.compose.network' -cne 'default') { throw 'Benchmark network belongs to another project' }
        $attached = @($Network.Containers.PSObject.Properties.Name | Where-Object { $_ })
        if (@($attached | Where-Object { $_ -cnotin $Containers.Id }).Count) { throw 'Benchmark network has an unowned container' }
        if ($labels.$ownerLabel -or $labels.$runLabel) {
            if ($labels.$ownerLabel -cne $owner -or $labels.$runLabel -cne $Token) { throw 'Benchmark network belongs to another checkout or run' }
        } elseif (!$legacy.Count) {
            throw 'Cannot verify ownership of the legacy benchmark network'
        }
    }
}

function New-Secret {
    return ([guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N'))
}

function Write-RunState([guid]$Id) {
    New-Item -ItemType Directory -Force $state | Out-Null
    $settings = @("BENCH_RUN_ID=$Id", "BENCH_COMPOSE_OWNER=$owner", "BENCH_COMPOSE_RUN=$($Id.ToString('N'))",
        "BENCH_DB_PASSWORD=$(New-Secret)", "BENCH_JWT_SECRET=$(New-Secret)", "BENCH_INTERNAL_KEY=$(New-Secret)")
    $stream = [IO.File]::Open($secretFile, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try {
        $bytes = [Text.Encoding]::ASCII.GetBytes(($settings -join [Environment]::NewLine) + [Environment]::NewLine)
        $stream.Write($bytes, 0, $bytes.Length)
    } finally { $stream.Dispose() }
}

function Start-Benchmark([string[]]$ComposeArgs) {
    Invoke-Docker ($ComposeArgs + @('up','-d'))
    $containers = @(Get-ProjectContainers)
    Assert-ProjectOwner $containers (Get-ProjectNetwork) $env:BENCH_COMPOSE_RUN $env:BENCH_DB_PASSWORD
    $database = @($containers | Where-Object { $_.Labels.'com.docker.compose.service' -ceq 'mysql' })
    if ($database.Count -ne 1) { throw 'Cannot identify the benchmark database' }
    $mysql = $database[0].Id
    $env:MYSQL_PWD = $env:BENCH_DB_PASSWORD
    $ready = $false
    for ($i=0; $i -lt 90; $i++) {
        if ($env:BENCH_FREE_GIB) {
            $availableGiB = if ($windowsHost) { [double](node -p "require('node:os').freemem()/1024**3") } else {
                $available = Select-String -LiteralPath /proc/meminfo -Pattern '^MemAvailable:\s+(\d+) kB$'
                if (!$available) { throw 'Cannot determine available host memory' }
                [double]$available.Matches[0].Groups[1].Value / 1MB
            }
            if ($availableGiB -lt [double]$env:BENCH_FREE_GIB) { throw 'Host RAM reserve reached during database startup' }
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
    Write-Output 'Benchmark MySQL schema ready'
    & (Join-Path $PSScriptRoot 'start-apps.ps1')
}

function Invoke-BenchmarkEnvironment {
    $exists = Test-Path -LiteralPath $secretFile
    if ($Action -eq 'up') {
        if ($exists) { throw 'An isolated benchmark already exists. Use down before a new run.' }
        if (@(Get-ProjectContainers).Count -or (Get-ProjectNetwork)) { throw 'This Docker project already exists' }
        $id = if ($RunId -eq [guid]::Empty) { [guid]::NewGuid() } else { $RunId }
        Write-RunState $id
    } elseif (!$exists) {
        throw 'No benchmark state for this checkout'
    }

    $settings = ConvertFrom-StringData (Get-Content -Raw -LiteralPath $secretFile)
    $id = [guid]::ParseExact($settings['BENCH_RUN_ID'],'D')
    if ($RunId -ne [guid]::Empty -and $RunId -ne $id) {
        if ($Action -eq 'down') { return }
        throw 'Benchmark state belongs to another run'
    }
    $token = $id.ToString('N')
    if ($settings.ContainsKey('BENCH_COMPOSE_OWNER') -or $settings.ContainsKey('BENCH_COMPOSE_RUN')) {
        if ($settings['BENCH_COMPOSE_OWNER'] -cne $owner -or $settings['BENCH_COMPOSE_RUN'] -cne $token) { throw 'Benchmark state owner or run does not match' }
    }
    $env:BENCH_COMPOSE_OWNER = $owner
    $env:BENCH_COMPOSE_RUN = $token
    $env:BENCH_DB_PASSWORD = $settings['BENCH_DB_PASSWORD']
    $env:BENCH_GRAFANA_PASSWORD = [guid]::NewGuid().ToString('N')
    $argsCompose = @('compose','--env-file',$secretFile,'-p',$project) + $files
    if ($settings.ContainsKey('BENCH_COMPOSE_OWNER')) { $argsCompose += @('-f',$ownedNetwork) }
    if ($Action -eq 'up') {
        Start-Benchmark $argsCompose
        return
    }

    $containers = @(Get-ProjectContainers)
    $network = Get-ProjectNetwork
    Assert-ProjectOwner $containers $network $token $env:BENCH_DB_PASSWORD
    $argsCompose += @('--profile','monitoring')
    if ($Action -eq 'down') {
        try { & (Join-Path $PSScriptRoot 'stop-apps.ps1') }
        finally {
            if ($containers.Count -or $network) {
                Invoke-Docker ($argsCompose + @('down','-v'))
                if (@(Get-ProjectContainers).Count -or (Get-ProjectNetwork)) { throw 'Benchmark Compose resources remain after teardown' }
            }
        }
        Remove-Item -LiteralPath $secretFile
        return
    }
    if ('mysql' -cnotin $containers.Labels.'com.docker.compose.service') { throw 'Start the isolated environment first' }
    Invoke-Docker ($argsCompose + @('create','prometheus','grafana'))
    Invoke-Docker @('cp',(Join-Path $PSScriptRoot 'prometheus.yml'),"${project}-prometheus-1:/etc/prometheus/chain.yml")
    $monitor = Join-Path $repo 'monitoring/grafana'
    Invoke-Docker @('cp',(Join-Path $monitor 'provisioning/.'),"${project}-grafana-1:/etc/grafana/provisioning")
    Invoke-Docker @('cp',(Join-Path $monitor 'dashboards'),"${project}-grafana-1:/var/lib/grafana/dashboards")
    Invoke-Docker ($argsCompose + @('start','prometheus','grafana'))
}

$lockName = if ($windowsHost) { 'Global\mall-chain-bench-compose' } else { 'mall-chain-bench-compose' }
$lock = [Threading.Mutex]::new($false,$lockName)
$taken = $false
$previous = @{}
try {
    try { $taken = $lock.WaitOne() } catch [Threading.AbandonedMutexException] { $taken = $true }
    foreach ($name in 'BENCH_COMPOSE_OWNER','BENCH_COMPOSE_RUN','BENCH_DB_PASSWORD','BENCH_GRAFANA_PASSWORD','MYSQL_PWD') {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name)
    }
    Invoke-BenchmarkEnvironment
} finally {
    foreach ($name in $previous.Keys) { [Environment]::SetEnvironmentVariable($name,$previous[$name]) }
    if ($taken) { $lock.ReleaseMutex() }
    $lock.Dispose()
}
