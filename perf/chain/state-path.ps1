$base = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../../target/chain-benchmark'))
if (!$env:BENCH_RUN_KEY) { return $base }
if ($env:BENCH_RUN_KEY -cnotmatch '^[0-9a-f]{32}$') { throw 'Invalid isolated benchmark run key' }
Join-Path $base $env:BENCH_RUN_KEY
