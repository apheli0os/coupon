param()

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$base = '83488c360776a90b3bc4730761559edb8211a335'
$state = & (Join-Path $PSScriptRoot 'state-path.ps1')
$out = Join-Path $state 'rolling-baseline'
$scratch = Join-Path $state ('rolling-build-' + [guid]::NewGuid().ToString('N'))
if (Test-Path -LiteralPath $out) { throw 'Baseline output already exists' }
$release = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'release' }
if (!$release -or !(Test-Path -LiteralPath $release) -or
    !(Select-String -LiteralPath $release -Pattern '^JAVA_VERSION="17(?:\.|")' -Quiet)) {
    throw 'Set JAVA_HOME to a JDK 17 installation for the pinned baseline'
}
New-Item -ItemType Directory -Path $scratch -Force | Out-Null
$previousMavenOptions = $env:MAVEN_OPTS
try {
    $zip = Join-Path $scratch 'source.zip'
    & git -C $repo archive -o $zip $base pom.xml mall-common mall-gateway mall-seckill-service mall-order-service mall-coupon-service config
    if ($LASTEXITCODE) { throw 'Pinned baseline source unavailable' }
    $source = Join-Path $scratch 'source'
    Expand-Archive -LiteralPath $zip -DestinationPath $source
    Remove-Item -LiteralPath $zip
    $env:MAVEN_OPTS = '-Xms48m -Xmx256m -XX:+UseSerialGC -XX:ActiveProcessorCount=2'
    Push-Location $source
    try {
        & mvn -o -B -pl 'mall-order-service,mall-seckill-service' -am package '-Dmaven.test.skip=true'
        if ($LASTEXITCODE) { throw 'Offline baseline build failed' }
    } finally { Pop-Location }
    $staged = (New-Item -ItemType Directory -Path (Join-Path $scratch 'artifacts')).FullName
    $files = [ordered]@{}
    foreach ($service in @('order','seckill')) {
        $name = "mall-$service-service"
        $jar = Join-Path $staged "$service.jar"
        Copy-Item -LiteralPath (Join-Path $source "$name/target/$name-1.0.0-SNAPSHOT.jar") -Destination $jar
        $files[$service] = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
    }
    @{commit=$base;sha256=$files} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $staged 'manifest.json') -Encoding ascii
    $target = [IO.Path]::GetFullPath($out)
    if ((Split-Path -Parent $staged) -ne (Resolve-Path -LiteralPath $scratch).Path -or
        (Split-Path -Parent $target) -ne (Resolve-Path -LiteralPath $state).Path -or
        (Split-Path -Leaf $target) -cne 'rolling-baseline') { throw 'Unexpected baseline output location' }
    [IO.Directory]::Move($staged, $target)
} finally {
    $env:MAVEN_OPTS = $previousMavenOptions
    $resolvedScratch = (Resolve-Path -LiteralPath $scratch).Path
    if ((Split-Path -Parent $resolvedScratch) -ne (Resolve-Path -LiteralPath $state).Path -or
        (Split-Path -Leaf $resolvedScratch) -notmatch '^rolling-build-[0-9a-f]{32}$') { throw 'Unexpected baseline scratch path' }
    Remove-Item -LiteralPath $resolvedScratch -Recurse -Force
}
