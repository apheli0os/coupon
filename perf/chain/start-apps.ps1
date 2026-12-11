param([ValidateSet('all','coupon','order','order-peer','seckill','gateway','gateway-peer')][string]$Service = 'all')

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$benchDir = & (Join-Path $PSScriptRoot 'state-path.ps1')
$windowsHost = [Environment]::OSVersion.Platform -eq [PlatformID]::Win32NT
$java = if ($windowsHost) { 'java.exe' } else { 'java' }
$jdk = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME "bin/$java" } else { (Get-Command $java).Source }
$secrets = ConvertFrom-StringData (Get-Content -LiteralPath (Join-Path $benchDir 'local.env') -Raw)
$env:DB_PASSWORD = $secrets['BENCH_DB_PASSWORD']
$env:JWT_SECRET = $secrets['BENCH_JWT_SECRET']
$env:MALL_INTERNAL_KEY = $secrets['BENCH_INTERNAL_KEY']
$env:MYSQL_PORT = '33406'
$env:REDIS_PORT = '33479'
$env:KAFKA_BOOTSTRAP = '127.0.0.1:33492'
$env:SERVER_ADDRESS = '127.0.0.1'
$env:MALL_SENTINEL_SECKILL_MAX_CONCURRENT = if ($env:BENCH_RAW -eq '1') { [string]([int]$env:BENCH_CLIENT_INFLIGHT + 256) } else { '256' }
$env:GATEWAY_ADAPTIVE_KAFKA_ENABLED = 'true'
$admissionMode = if ($env:SECKILL_ADMISSION_MODE) { $env:SECKILL_ADMISSION_MODE } else { 'sql-durable' }
$gatewaySettings = @()
if ($admissionMode -eq 'sql-durable') {
    if (!$env:GATEWAY_ADAPTIVE_KAFKA_TOPIC) { $gatewaySettings += '--mall.gateway.adaptive.kafka.topic=seckill-admission-v2' }
    if (!$env:GATEWAY_ADAPTIVE_KAFKA_GROUP) { $gatewaySettings += '--mall.gateway.adaptive.kafka.group=order-admission-v2-group' }
}

$common = @(
    '--spring.cloud.nacos.discovery.enabled=false', '--spring.cloud.nacos.config.enabled=false',
    '--spring.cloud.service-registry.auto-registration.enabled=false', '--spring.main.banner-mode=off',
    '--logging.level.com.mall=warn',
    '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[0].uri=http://127.0.0.1:33182',
    '--spring.cloud.discovery.client.simple.instances.mall-order-service[0].uri=http://127.0.0.1:33183'
)
if ($env:BENCH_HTTP_HA -eq '1') {
    $env:MALL_ORDER_EXPORT_DIRECTORY = Join-Path $benchDir 'shared-order-exports'
    $common += '--spring.cloud.discovery.client.simple.instances.mall-order-service[1].uri=http://127.0.0.1:33187'
    $common += '--spring.cloud.loadbalancer.configurations=health-check'
    $common += '--spring.cloud.loadbalancer.health-check.interval=1s'
}
if ($env:BENCH_COUPON_APP -eq '1') {
    $common += '--spring.cloud.discovery.client.simple.instances.mall-coupon-service[0].uri=http://127.0.0.1:33181'
}
if ($env:BENCH_ADMISSION_MAX_AGE) { $common += "--mall.seckill.admission.max-age=$env:BENCH_ADMISSION_MAX_AGE" }

function Start-BenchApp([string]$name, [string]$module, [int]$port, [string[]]$options) {
    if ($Service -ne 'all' -and $Service -ne $name) { return }
    $pidPath = Join-Path $benchDir "$name.pid"
    if (Test-Path -LiteralPath $pidPath) { throw "$name already has a PID file." }
    $jar = Join-Path $repo "$module/target/$module-1.0.0-SNAPSHOT.jar"
    $appHome = (New-Item -ItemType Directory -Force -Path (Join-Path $benchDir "runtime-$name")).FullName
    $vm = @('-Xms128m', '-Xmx384m', '-XX:ActiveProcessorCount=4', '-Duser.timezone=Asia/Shanghai',
        ('"-Duser.home=' + $appHome + '"'), ('"-Djava.io.tmpdir=' + $appHome + '"'),
        ('"-Dcsp.sentinel.log.dir=' + $appHome + '"'))
    $arguments = $vm + @('-jar', ('"' + $jar + '"'), "--server.port=$port") + $common + $options
    $launch = @{
        FilePath = $jdk
        ArgumentList = $arguments
        WorkingDirectory = $benchDir
        PassThru = $true
        RedirectStandardOutput = Join-Path $benchDir "$name.log"
        RedirectStandardError = Join-Path $benchDir "$name.err.log"
    }
    if ($windowsHost) { $launch.WindowStyle = 'Hidden' }
    $process = Start-Process @launch
    try { $process.Id | Set-Content -LiteralPath $pidPath -Encoding ascii }
    catch {
        if (!$process.HasExited) { $process.Kill() }
        throw
    }
    Write-Output "$name PID $($process.Id)"
}

$orderSettings = @('--spring.profiles.active=dev')
if (!$env:KAFKA_CONCURRENCY) { $orderSettings += '--spring.kafka.listener.concurrency=8' }
Start-BenchApp 'order' 'mall-order-service' 33183 $orderSettings
if ($env:BENCH_COUPON_APP -eq '1' -or $Service -eq 'coupon') {
    Start-BenchApp 'coupon' 'mall-coupon-service' 33181 @('--spring.profiles.active=dev')
}
if ($Service -eq 'order-peer') {
    Start-BenchApp 'order-peer' 'mall-order-service' 33187 ($orderSettings + '--mall.worker-id=4')
}
$seckillSettings = @(if ($env:BENCH_RAW -eq '1') { '--spring.profiles.active=dev,bench-raw' } else { '--spring.profiles.active=dev' })
$seckillSettings += "--mall.seckill.admission.mode=$admissionMode"
if ($env:BENCH_SECKILL_REDIS_PORT) {
    $seckillRedisPort = [int]$env:BENCH_SECKILL_REDIS_PORT
    if ($seckillRedisPort -lt 1024 -or $seckillRedisPort -gt 65535) { throw 'Invalid benchmark Redis port' }
    $seckillSettings += "--spring.data.redis.port=$seckillRedisPort"
}
Start-BenchApp 'seckill' 'mall-seckill-service' 33182 $seckillSettings
Start-BenchApp 'gateway' 'mall-gateway' 33180 $gatewaySettings
if ($Service -eq 'gateway-peer') {
    Start-BenchApp 'gateway-peer' 'mall-gateway' 33188 $gatewaySettings
}
