param(
    [Parameter(Mandatory = $true)][string]$Branch,
    [Parameter(Mandatory = $true)][string]$Message,
    [string]$PrTitle = "",
    [string]$PrBody = "",
    [switch]$NoAutoMerge,
    [switch]$AutoMerge,
    [switch]$FullLocal,
    [switch]$WithContainers,
    [switch]$BenchmarkOnly,
    [switch]$HostedCandidate,
    [long]$ReviewHosted = 0,
    [ValidateSet('component-pay','component-direct-wallet','component-direct-wallet-reverse','component-redis-wallet','component-redis-wallet-reverse','component-wallet-fill','component-wallet-fill-reverse','component-wallet-ceiling','component-wallet-burst','component-wallet-auth','component-wallet-auth-reverse','component-green','component-create','component-plain','component-poll','component-poll-reverse','component-existing','component-instant','component-delivery','component-capture-pair','component-capture-reverse','component-notify-pair','component-notify-reverse','component-expedite-pair','component-expedite-reverse','component-bind-pair','component-bind-reverse','component-admit-pair','component-admit-reverse','component-quota-pair','component-quota-reverse','component-lanes-pair','component-lanes-reverse','component-pay-poll','component-pay-poll-reverse','component-pay-workers','component-pay-workers-reverse','component-pay-width','component-pay-width-reverse','component-stages','component-recovery','component-issuer','component-pools','component-preload','component-redemption','component-redemption-pair','component-redemption-reverse')][string]$Component,
    [switch]$MerchantDrain,
    [switch]$CheckoutPaths,
    [switch]$CouponGrace,
    [switch]$PaymentPriority,
    [switch]$OrderReadiness,
    [switch]$ExtendedOrderWait,
    [switch]$BackgroundFetch,
    [switch]$JdbcSession,
    [switch]$ProtectedProfile,
    [switch]$DispatchLinger,
    [switch]$CheckoutHotspots,
    [switch]$CaptureBatches,
    [switch]$WiderCouponWait,
    [switch]$WalletBinding,
    [switch]$BoundCharges,
    [switch]$SalesInsert,
    [switch]$IssueLedger,
    [switch]$FenceTiming,
    [switch]$QueryRecovery,
    [switch]$ServingNode,
    [switch]$LeanCheckout,
    [switch]$DeliveryBudget,
    [switch]$BindingReads,
    [switch]$QuoteContext,
    [switch]$RetryPacing,
    [switch]$FirstSignal,
    [switch]$ProtectPayments,
    [switch]$CombinedEvents,
    [switch]$WithTransactionChecks,
    [long]$PromoteBenchmark = 0,
    [ValidateSet('1','2')][string]$IssuerBuckets = '1',
    [ValidateSet('none', 'wake', 'redo', 'heap', 'compression', 'buckets', 'blocks', 'producer', 'view', 'width', 'revocation', 'templates', 'wallet', 'session', 'first', 'first-session', 'striped-wake', 'striped-keepalive', 'striped-buffer', 'striped-fused', 'striped-fused-reverse', 'async', IgnoreCase = $false)][string]$IssuerControl = 'none',
    [ValidateSet('64x128', '64x256', '128x256', IgnoreCase = $false)][string]$IssuerProfile = '64x128',
    [ValidateSet('0', '12')][string]$IssuerWaitMs = '0',
    [ValidateSet('1600', '2000', '2250', '2500', '3000', '4000', '4500', '10000')][string]$IssuerTarget = '2000'
)

$ErrorActionPreference = "Stop"

if ($AutoMerge -and $NoAutoMerge) {
    throw "Choose only one merge policy."
}
if ($ExtendedOrderWait -and -not $OrderReadiness) {
    throw "The extended order wait requires -CheckoutPaths -OrderReadiness."
}
if ($CombinedEvents -and (-not $RetryPacing -or $FirstSignal -or $ProtectPayments)) {
    throw "The event comparison requires -RetryPacing without -FirstSignal or -ProtectPayments."
}
if ($ProtectPayments -and (-not $RetryPacing -or $FirstSignal)) {
    throw "The payment priority trial requires -RetryPacing without -FirstSignal."
}
if ($FirstSignal -and -not $RetryPacing) {
    throw "The first-read comparison requires -RetryPacing."
}
if ($RetryPacing -and -not $QuoteContext) {
    throw "The retry comparison requires -QuoteContext."
}
if ($QuoteContext -and -not $BindingReads) {
    throw "The quote comparison requires -BindingReads."
}
if ($BindingReads -and -not $DeliveryBudget) {
    throw "The binding comparison requires -DeliveryBudget."
}
if ($DeliveryBudget -and -not $LeanCheckout) {
    throw "The notification deadline comparison requires -LeanCheckout."
}
if ($LeanCheckout -and -not $ServingNode) {
    throw "The low overhead checkout comparison requires -ServingNode."
}
if ($ServingNode -and (-not $FenceTiming -or $QueryRecovery)) {
    throw "Serving node comparison requires -WalletBinding -FenceTiming without query recovery."
}
if ($QueryRecovery -and -not $FenceTiming) {
    throw "Query discovery recovery requires -WalletBinding -FenceTiming."
}
if ($FenceTiming -and (-not $WalletBinding -or $IssueLedger -or $SalesInsert)) {
    throw "Admission timing requires wallet binding without ledger or sales comparisons."
}
if ($IssueLedger -and (-not $WalletBinding -or $SalesInsert)) {
    throw "The ledger comparison requires wallet binding without sales batching."
}
if ($SalesInsert -and -not $WalletBinding) {
    throw "The sales comparison requires -CheckoutPaths -ProtectedProfile -WalletBinding."
}
if ($BoundCharges -and (-not $CaptureBatches)) {
    throw "Bound payment comparison requires -CheckoutPaths -ProtectedProfile -CaptureBatches."
}
if ($WalletBinding -and (-not $ProtectedProfile -or $DispatchLinger -or $CheckoutHotspots -or $CaptureBatches -or $WiderCouponWait)) {
    throw "Wallet binding requires the protected profile without other comparisons."
}
if ($WiderCouponWait -and (-not $ProtectedProfile -or $DispatchLinger -or $CheckoutHotspots -or $CaptureBatches)) {
    throw "Coupon notification coverage requires the protected profile without other comparisons."
}
if ($CaptureBatches -and (-not $ProtectedProfile -or $DispatchLinger -or $CheckoutHotspots)) {
    throw "Capture batching requires the protected profile without other comparisons."
}
if ($CheckoutHotspots -and (-not $ProtectedProfile -or $DispatchLinger)) {
    throw "Sampling requires the protected profile without a dispatch comparison."
}
if ($DispatchLinger -and -not $ProtectedProfile) {
    throw "The dispatch comparison requires -CheckoutPaths -ProtectedProfile."
}
if ($ProtectedProfile -and (-not $CheckoutPaths -or $CouponGrace -or $PaymentPriority -or $OrderReadiness -or $BackgroundFetch -or $JdbcSession)) {
    throw "The protected profile requires -CheckoutPaths alone."
}
if ($JdbcSession -and (-not $CheckoutPaths -or $CouponGrace -or $PaymentPriority -or $OrderReadiness -or $BackgroundFetch)) {
    throw "The JDBC session comparison requires -CheckoutPaths alone."
}
if ($BackgroundFetch -and (-not $CheckoutPaths -or $CouponGrace -or $PaymentPriority -or $OrderReadiness)) {
    throw "Background fetch comparison requires -CheckoutPaths alone."
}
if ($OrderReadiness -and (-not $CheckoutPaths -or $CouponGrace -or $PaymentPriority)) {
    throw "Order readiness requires -CheckoutPaths alone."
}
if ($PaymentPriority -and (-not $CheckoutPaths -or $CouponGrace)) {
    throw "Payment priority requires -CheckoutPaths alone. Both stacks include the same coupon rollout."
}
if ($CouponGrace -and -not $CheckoutPaths) {
    throw "Coupon receipt timing requires -CheckoutPaths."
}
if ($CheckoutPaths -and (-not $BenchmarkOnly -or $MerchantDrain -or $WithTransactionChecks -or
        $PSBoundParameters.ContainsKey('IssuerControl') -or $PSBoundParameters.ContainsKey('IssuerTarget') -or
        $PSBoundParameters.ContainsKey('IssuerProfile') -or $PSBoundParameters.ContainsKey('IssuerBuckets') -or
        $PSBoundParameters.ContainsKey('IssuerWaitMs'))) {
    throw "Use -CheckoutPaths with -BenchmarkOnly and no other experiment settings."
}
if ($WithTransactionChecks -and (-not $BenchmarkOnly -or $MerchantDrain -or $IssuerControl -ne 'wallet')) {
    throw "The protected wallet and admission companion requires a wallet-only comparison on a benchmark branch."
}
if ($Component -and (-not $BenchmarkOnly -or ($PSBoundParameters.Keys | Where-Object {
    $_ -notin @('Branch','Message','BenchmarkOnly','Component','NoAutoMerge')
}))) {
    throw "Use -Component with -BenchmarkOnly and no other experiment settings."
}
if ($MerchantDrain -and (-not $BenchmarkOnly -or $IssuerControl -ne 'none' -or
        $PSBoundParameters.ContainsKey('IssuerTarget') -or $PSBoundParameters.ContainsKey('IssuerProfile') -or
        $PSBoundParameters.ContainsKey('IssuerBuckets') -or $PSBoundParameters.ContainsKey('IssuerWaitMs'))) {
    throw "Use -MerchantDrain with -BenchmarkOnly and no issuer settings."
}
if ($IssuerTarget -eq '4500' -and (-not $BenchmarkOnly -or
        $IssuerControl -notin @('striped-wake', 'striped-keepalive', 'striped-buffer'))) {
    throw "The 4500 target is reserved for isolated striped comparisons."
}
if ($IssuerControl -eq 'async' -and $IssuerTarget -ne '10000') {
    throw "Async diagnostics require the bounded direct burst."
}
if ($IssuerTarget -eq '10000' -and (-not $BenchmarkOnly -or $IssuerControl -notin @('none', 'async') -or
        $IssuerWaitMs -ne '12' -or $IssuerProfile -ne '64x256' -or $IssuerBuckets -ne '2')) {
    throw "The short burst is diagnostic only. Use two buckets, 64x256 and 12 ms without a reference."
}
if ($IssuerControl -ne 'none' -and (-not $BenchmarkOnly -or $IssuerWaitMs -eq '0')) {
    throw "A paired comparison needs a direct benchmark with a positive wait budget."
}
if ($IssuerControl -in @('striped-fused', 'striped-fused-reverse') -and
        ($IssuerBuckets -ne '2' -or $IssuerWaitMs -ne '12' -or $IssuerProfile -notin @('64x128', '64x256'))) {
    throw "Fused comparisons require two buckets, 64x128 or 64x256 and a 12 ms wait."
}
if ($IssuerControl -in @('striped-wake', 'striped-keepalive', 'striped-buffer') -and
        ($IssuerBuckets -ne '2' -or $IssuerWaitMs -ne '12' -or $IssuerProfile -ne '64x256')) {
    throw "Striped comparisons require two buckets, 64x256 and a 12 ms wait."
}
if ($IssuerControl -in @('first', 'first-session') -and ($IssuerBuckets -ne '2' -or $IssuerWaitMs -ne '12')) {
    throw "A first request comparison requires two buckets and a 12 ms wait."
}
if ($IssuerControl -in @('buckets', 'blocks', 'view') -and $IssuerBuckets -ne '2') {
    throw "A bucket comparison requires the two-bucket candidate."
}
if ($IssuerControl -eq 'width' -and $IssuerProfile -ne '128x256') {
    throw "A width comparison requires a 128x256 candidate."
}
if ($IssuerControl -in @('templates', 'wallet') -and ($IssuerBuckets -ne '2' -or $IssuerProfile -ne '64x256' -or $IssuerTarget -ne '1600')) {
    throw "Template diagnostics require two buckets, 64x256 and the bounded 1600 target."
}
$reviewing = $ReviewHosted -gt 0
$hosted = $HostedCandidate -or $reviewing
if ($ReviewHosted -lt 0 -or ($hosted -and ($Branch -cnotmatch '^ai/hosted-[a-z0-9][a-z0-9-]*$' -or
        ($HostedCandidate -and $reviewing) -or -not $NoAutoMerge -or ($PSBoundParameters.Keys | Where-Object {
            $_ -notin @('HostedCandidate','ReviewHosted','NoAutoMerge','Branch','Message','PrTitle','PrBody')
        })))) {
    throw "Hosted candidates require their own ai/hosted- branch and -NoAutoMerge."
}
$promoting = $PromoteBenchmark -gt 0
$experiment = $Branch -cmatch '^ai/bench-[a-z0-9][a-z0-9-]*$'
if ($PromoteBenchmark -lt 0 -or ($BenchmarkOnly -and $promoting) -or
        (($BenchmarkOnly -or $promoting) -and -not $experiment) -or
        (($BenchmarkOnly -or $promoting) -and ($FullLocal -or $WithContainers)) -or ($BenchmarkOnly -and $AutoMerge)) {
    throw "Use a dedicated ai/bench- branch with either -BenchmarkOnly or -PromoteBenchmark RUN_ID."
}
if ($promoting) {
    if ($PrBody -match '\[issuer-(?:[0-9]+x[0-9]+|wait-[0-9]+|buckets-[0-9]+)\]') {
        throw "Use IssuerProfile and IssuerWaitMs to match the measured settings."
    }
    if ($PrBody -notmatch '\[checkout-issuer-verified\]') {
        $PrBody = "[checkout-issuer-verified]`n`n" + $PrBody
    }
    $PrBody = "[issuer-$IssuerProfile] [issuer-wait-$IssuerWaitMs] [issuer-buckets-$IssuerBuckets]`n`n" + $PrBody
}
$requestMerge = -not $NoAutoMerge -and -not $BenchmarkOnly
if ($Branch -notmatch "^ai/.+") {
    throw "Branch must start with 'ai/', got: $Branch"
}
if ($Branch -in @("main", "master")) {
    throw "Refusing to ship directly to protected branch: $Branch"
}
if ([string]::IsNullOrWhiteSpace($Message)) {
    throw "Commit message must not be blank"
}

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    @($Branch, $Message, $PrTitle, $PrBody) | python -B scripts/check_project_content.py --metadata
    if ($LASTEXITCODE -ne 0) { throw "Publication text rejected before ship." }
    & python -B scripts/check_project_content.py
    if ($LASTEXITCODE -ne 0) { throw "Project content check failed before ship." }
    $status = git status --porcelain
    if ($LASTEXITCODE -or (($promoting -or $reviewing) -and $status)) { throw "Promotion requires a clean checkout." }
    if (-not $status -and -not $promoting -and -not $reviewing) {
        throw "Working tree is clean; nothing to ship."
    }

    if (Test-Path -LiteralPath "scripts/verify_low_write.py") {
        throw "Publish from the reviewed release checkout without workstation tools."
    }
    $currentBranch = (git rev-parse --abbrev-ref HEAD).Trim()
    if ($LASTEXITCODE -ne 0) { throw "Cannot resolve source branch." }
    $reviewedHead = (git rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0) { throw "Cannot resolve source revision." }
    if (($promoting -or $hosted) -and $currentBranch -cne $Branch) { throw "Open the tested branch before promotion." }
    if ($currentBranch -ne $Branch) {
        git show-ref --verify --quiet "refs/heads/$Branch"
        if ($LASTEXITCODE -ne 1) { throw "Open the target branch in its own reviewed checkout before shipping." }
        $main = (git rev-parse --verify refs/remotes/origin/main).Trim()
        if ($LASTEXITCODE -ne 0 -or $main -ne $reviewedHead) { throw "Start new branches at the reviewed origin/main revision." }
    }
    $repository = git remote get-url origin
    if ($LASTEXITCODE -ne 0 -or $repository -notmatch '^(?:https://github\.com/|git@github\.com:)([\w.-]+/[\w.-]+?)(?:\.git)?/?$') {
        throw "Cloud verification requires a GitHub origin."
    }
    $repo = $Matches[1]
    if ($requestMerge) {
        $settingsJson = gh api "repos/$repo"
        if ($LASTEXITCODE -ne 0) { throw "Cannot read merge settings." }
        $settings = $settingsJson | ConvertFrom-Json
        $publisherId = gh api user --jq '.id'
        if ($LASTEXITCODE -ne 0 -or !$publisherId -or $settings.owner.type -cne 'User' -or
                $publisherId -ne [string]$settings.owner.id -or !$settings.allow_auto_merge -or !$settings.allow_squash_merge) {
            throw "Owner auto-merge unavailable. Use -NoAutoMerge to publish for review."
        }
    }
    $remote = gh api "repos/$repo/branches/main"
    if ($LASTEXITCODE -ne 0) { throw "Cannot confirm required checks for main." }
    $branchInfo = $remote | ConvertFrom-Json
    $required = @($branchInfo.protection.required_status_checks.contexts)
    foreach ($check in @('unit-and-static','integration-test','formal-tla','frontend-build','secret-scan','high-risk-gate')) {
        if (-not $branchInfo.protected -or $required -cnotcontains $check) {
            throw "Missing required check on main: $check"
        }
    }
    $localBase = git rev-parse --verify refs/remotes/origin/main
    if ($LASTEXITCODE -ne 0 -or $branchInfo.commit.sha -ne $localBase) {
        throw "Refresh and review origin/main before publishing."
    }
    $fingerprint = python -B scripts/verify_changed.py --fingerprint
    if ($LASTEXITCODE -ne 0 -or $fingerprint -notmatch '^[0-9a-f]{64}$') { throw "Cannot identify candidate." }
    if ($experiment -or $hosted) {
        git merge-base --is-ancestor $localBase $reviewedHead
        if ($LASTEXITCODE) { throw "Refresh the experiment with the reviewed main revision." }
    }
    if ($hosted) {
        $visibility = gh api "repos/$repo" --jq '.visibility'
        if ($LASTEXITCODE -or $visibility -cne 'public') { throw "Hosted candidate requires a public repository." }
        & python -B scripts/verify_changed.py --plan --against-main
    } elseif ($promoting) {
        & python -B scripts/verify_changed.py --against-main
    } elseif ($WithContainers) {
        & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify-all.ps1") -WithContainers
    } elseif ($FullLocal) {
        & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify-all.ps1")
    } else {
        & python -B scripts/verify_changed.py
    }
    if ($LASTEXITCODE -ne 0) { throw "Verification gate failed; aborting ship." }

    if ($currentBranch -ne $Branch) {
        git checkout -b $Branch
        if ($LASTEXITCODE -ne 0) { throw "Cannot create $Branch." }
    }
    $activeBranch = git rev-parse --abbrev-ref HEAD
    if ($LASTEXITCODE -ne 0 -or $activeBranch -cne $Branch) { throw "Unexpected checkout after verification." }
    $activeHead = git rev-parse HEAD
    if ($LASTEXITCODE -ne 0 -or $activeHead -ne $reviewedHead) { throw "Source revision changed during verification." }

    $prJson = & gh pr list --repo $repo --state open --base main --head $Branch --json url,isCrossRepository,autoMergeRequest,isDraft,headRefOid,author
    if ($LASTEXITCODE -ne 0) { throw "Cannot inspect existing PR before publishing." }
    $existing = @((ConvertFrom-Json -InputObject $prJson) | Where-Object { $_ -and !$_.isCrossRepository })
    if ($existing.Count -gt 1) { throw "Multiple open pull requests for $Branch into main" }
    if (($BenchmarkOnly -or $promoting) -and $existing.Count) { throw "An active PR already exists." }
    if ($experiment -and -not ($BenchmarkOnly -or $promoting) -and -not $existing.Count) {
        throw "New benchmark PRs require -PromoteBenchmark RUN_ID."
    }
    $prUrl = $null
    if ($HostedCandidate -and $existing.Count -eq 1 -and -not $existing[0].isDraft) {
        throw "Hosted candidates may only update a draft."
    }
    if ($existing.Count -eq 1) {
        $prUrl = $existing[0].url
        if ($existing[0].headRefOid -cne $reviewedHead) { throw "Existing PR has a different head." }
        if ($requestMerge -and $existing[0].author.login -cne $settings.owner.login) {
            throw "Only owner-authored pull requests can use auto-merge."
        }
        if ($existing[0].autoMergeRequest) {
            & gh pr merge $prUrl --disable-auto
            if ($LASTEXITCODE -ne 0) { throw "Cannot disable prior auto-merge for $prUrl" }
        }
    }

    if ($reviewing) {
        & python -B scripts/check_project_content.py --outgoing
        if ($LASTEXITCODE) { throw "Cannot review outgoing tree." }
        $info = gh api "repos/$repo/actions/runs/$ReviewHosted"
        if ($LASTEXITCODE) { throw "Cannot read hosted checks." }
        $run = $info | ConvertFrom-Json
        $tip = gh api "repos/$repo/commits/$Branch" --jq '.sha'
        if ($LASTEXITCODE -or $tip -cne $reviewedHead -or $run.head_sha -cne $reviewedHead -or
                $run.head_branch -cne $Branch -or $run.head_repository.full_name -cne $repo -or
                $run.event -cne 'push' -or $run.path -cne '.github/workflows/hosted-candidate.yml' -or
                $run.conclusion -cne 'success' -or $run.status -cne 'completed') {
            throw "Hosted verification does not match the reviewed revision."
        }
        $jobs = gh api "repos/$repo/actions/runs/$ReviewHosted/jobs?filter=latest" --jq '.jobs[] | select(.conclusion == "success") | .name'
        if ($LASTEXITCODE -or $jobs -cnotcontains 'incremental' -or $jobs -cnotcontains 'issuance-integration' -or
                $jobs -cnotcontains 'issuance-models') {
            throw "Missing hosted checks."
        }
        if ((git status --porcelain) -or (git rev-parse HEAD) -cne $reviewedHead) { throw "Review checkout changed." }
    } elseif ($promoting) {
        & python -B scripts/check_project_content.py --outgoing
        if ($LASTEXITCODE) { throw "Outgoing history rejected." }
        & python -B scripts/check_benchmark_run.py $repo $Branch $reviewedHead $PromoteBenchmark $IssuerTarget $IssuerWaitMs $IssuerProfile $IssuerBuckets
        if ($LASTEXITCODE) { throw "No successful direct benchmark at this revision and target." }
        $checked = python -B scripts/verify_changed.py --fingerprint
        if ($LASTEXITCODE -or $checked -cne $fingerprint -or (git rev-parse HEAD) -cne $reviewedHead) {
            throw "Tested candidate changed."
        }
    } else {
        git add -A
        if ($LASTEXITCODE -ne 0) {
            throw "git add failed"
        }
        & python -B scripts/check_project_content.py --staged
        if ($LASTEXITCODE -ne 0) { throw "Index contains material that must stay local." }
        $checked = python -B scripts/verify_changed.py --fingerprint
        if ($LASTEXITCODE -ne 0 -or $fingerprint -cne $checked) { throw "Candidate changed after validation." }
        git diff --quiet
        if ($LASTEXITCODE -ne 0) { throw "Unstaged changes appeared during verification." }
        $verifiedTree = git write-tree
        if ($LASTEXITCODE -ne 0) { throw "Unable to identify staged files." }
        git commit -m $Message
        if ($LASTEXITCODE -ne 0) {
            throw "git commit failed"
        }
        $committedTree = git rev-parse 'HEAD^{tree}'
        if ($LASTEXITCODE -ne 0 -or $verifiedTree -ne $committedTree) { throw "Commit differs from verified tree. Push stopped." }
        & python -B scripts/check_project_content.py --outgoing
        if ($LASTEXITCODE -ne 0) { throw "Outgoing history contains material that must stay local." }
        git push -u origin $Branch
        if ($LASTEXITCODE -ne 0) {
            throw "git push failed"
        }
    }
    if ($HostedCandidate) {
        $publishedHead = git rev-parse HEAD
        if ($LASTEXITCODE -or $publishedHead -cne (gh api "repos/$repo/commits/$Branch" --jq '.sha')) {
            throw "Unexpected hosted candidate head."
        }
        Write-Output "Hosted validation pending for $publishedHead. No review or merge requested."
        return
    }
    if ($BenchmarkOnly) {
        $publishedHead = git rev-parse HEAD
        if ($LASTEXITCODE -or $publishedHead -cne (gh api "repos/$repo/commits/$Branch" --jq '.sha')) {
            throw "Unexpected experiment head."
        }
        if ($CheckoutPaths) {
            $pathMode = if ($CombinedEvents) {
                'checkout-relay'
            } elseif ($ProtectPayments) {
                'checkout-protect'
            } elseif ($FirstSignal) {
                'checkout-signal'
            } elseif ($RetryPacing) {
                'checkout-recheck'
            } elseif ($QuoteContext) {
                'checkout-quote'
            } elseif ($BindingReads) {
                'checkout-bind'
            } elseif ($DeliveryBudget) {
                'checkout-budget'
            } elseif ($LeanCheckout) {
                'checkout-lean'
            } elseif ($ServingNode) {
                'checkout-node'
            } elseif ($QueryRecovery) {
                'checkout-query'
            } elseif ($FenceTiming) {
                'checkout-fence'
            } elseif ($IssueLedger) {
                'checkout-ledger'
            } elseif ($SalesInsert) {
                'checkout-sales'
            } elseif ($BoundCharges) {
                'checkout-charges'
            } elseif ($WalletBinding) {
                'checkout-wallet'
            } elseif ($WiderCouponWait) {
                'checkout-notify'
            } elseif ($CaptureBatches) {
                'checkout-capture'
            } elseif ($CheckoutHotspots) {
                'checkout-hotspots'
            } elseif ($DispatchLinger) {
                'checkout-dispatch'
            } elseif ($ProtectedProfile) {
                'checkout-tuned'
            } elseif ($JdbcSession) {
                'checkout-jdbc'
            } elseif ($BackgroundFetch) {
                'checkout-background'
            } elseif ($ExtendedOrderWait) {
                'checkout-window'
            } elseif ($OrderReadiness) {
                'checkout-ready'
            } elseif ($PaymentPriority) {
                'checkout-intake'
            } elseif ($CouponGrace) {
                'checkout-grace'
            } else {
                'checkout-paths'
            }
            gh workflow run checkout-performance.yml --repo $repo --ref $Branch -f "mode=$pathMode"
            if ($LASTEXITCODE) { throw "Path comparison dispatch failed. Inspect existing runs before retrying." }
            Write-Output "Requested hosted $pathMode for $publishedHead. No PR opened."
            return
        }
        if ($Component) {
            gh workflow run checkout-performance.yml --repo $repo --ref $Branch -f "mode=$Component"
            if ($LASTEXITCODE) { throw "Component dispatch failed. Inspect existing runs before retrying." }
            Write-Output "Requested hosted $Component for $publishedHead. No PR opened."
            return
        }
        if ($MerchantDrain) {
            gh workflow run checkout-performance.yml --repo $repo --ref $Branch -f mode=merchant-drain
            if ($LASTEXITCODE) { throw "Merchant drain dispatch failed. Inspect existing runs before retrying." }
            Write-Output "Requested isolated merchant drain for $publishedHead. No PR opened."
            return
        }
        $mode = if ($WithTransactionChecks) { 'wallet-checks' } else { 'claims-fast' }
        gh workflow run checkout-performance.yml --repo $repo --ref $Branch -f "mode=$mode" -f "issuer_target=$IssuerTarget" -f "issuer_wait_ms=$IssuerWaitMs" -f "issuer_profile=$IssuerProfile" -f "issuer_control=$IssuerControl" -f "issuer_buckets=$IssuerBuckets"
        if ($LASTEXITCODE) { throw "Dispatch failed. Inspect the branch and its runs before retrying." }
        Write-Output "Requested $mode for $publishedHead at $IssuerTarget/s with $IssuerWaitMs ms admission wait and $IssuerProfile batch and workers. No PR opened."
        return
    }

    if (!$prUrl) {
        $title = if ([string]::IsNullOrWhiteSpace($PrTitle)) { $Message } else { $PrTitle }
        $body = if ([string]::IsNullOrWhiteSpace($PrBody)) {
            "Incremental checks passed. Full CI on this revision is required before merge."
        } else {
            $PrBody
        }
        $create = @('pr', 'create', '--repo', $repo, '--base', 'main', '--head', $Branch, '--title', $title, '--body', $body)
        if (-not $requestMerge) { $create += '--draft' }
        $prUrl = (& gh @create)
        if ($LASTEXITCODE -ne 0 -or !$prUrl) { throw "gh pr create failed" }
    }
    if (-not $requestMerge) {
        Write-Output "PR awaiting manual review: $prUrl"
        return
    }
    $published = gh pr view $prUrl --json author,headRefOid,baseRefName,isCrossRepository,state
    if ($LASTEXITCODE -ne 0) { throw "Cannot verify published pull request." }
    $published = $published | ConvertFrom-Json
    $head = git rev-parse --verify HEAD
    if ($LASTEXITCODE -ne 0 -or $published.headRefOid -cne $head -or $published.author.login -cne $settings.owner.login -or
            $published.isCrossRepository -or $published.state -cne 'OPEN' -or $published.baseRefName -cne 'main') {
        throw "Published PR no longer matches the owner, revision or destination."
    }
    if ($existing.Count -eq 1 -and $existing[0].isDraft) {
        & gh pr ready $prUrl
        if ($LASTEXITCODE -ne 0) { throw "Cannot mark PR ready for review." }
    }
    & gh pr merge $prUrl --auto --squash --match-head-commit $head
    if ($LASTEXITCODE -ne 0) { throw "Could not enable squash auto-merge for $prUrl" }
    Write-Output "Requested squash auto-merge: $prUrl"
} finally {
    Pop-Location
}
