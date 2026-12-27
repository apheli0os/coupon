function Get-SmokeStartupCause {
    param([AllowNull()][AllowEmptyCollection()][string[]]$Lines)

    $categories = [ordered]@{
        registry_limited = 'toomanyrequests|pull rate limit|429 too many requests|status code[: ]+429\b'
        registry_access = 'pull access denied|authentication required|unauthorized:|manifest unknown|no matching manifest'
        daemon_unavailable = 'cannot connect to the docker daemon|is the docker daemon running|error during connect'
        disk_exhausted = 'no space left on device|disk quota exceeded'
        memory_exhausted = 'cannot allocate memory|out of memory|oomkilled'
        port_conflict = 'address already in use|port is already allocated|ports are not available'
        dns_lookup = 'no such host|temporary failure in name resolution|server misbehaving'
        image_transfer = 'failed to (pull|resolve reference|copy: httpReadSeeker)|error pulling image|unexpected EOF'
        dependency_not_ready = 'dependency failed to start|container .+ is unhealthy'
        connection_timeout = 'i/o timeout|TLS handshake timeout|context deadline exceeded|connection timed out'
        schema_failure = 'ERROR [0-9]{4} \([A-Z0-9]{5}\)'
    }
    foreach ($key in $categories.Keys) {
        if ($Lines -match $categories[$key]) { return $key }
    }
    return 'unclassified'
}
