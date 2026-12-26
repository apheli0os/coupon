param(
    [Parameter(Mandatory = $true)][string]$Branch,
    [Parameter(Mandatory = $true)][string]$Message,
    [string]$PrTitle = "",
    [string]$PrBody = "",
    [switch]$NoAutoMerge,
    [switch]$AutoMerge,
    [switch]$FullLocal,
    [switch]$WithContainers
)

$ErrorActionPreference = "Stop"

if ($AutoMerge -and $NoAutoMerge) {
    throw "Choose only one merge policy."
}
$requestMerge = -not $NoAutoMerge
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
    if (-not $status) {
        throw "Working tree is clean; nothing to ship."
    }

    if (Test-Path -LiteralPath "scripts/verify_low_write.py") {
        throw "Publish from the reviewed release checkout without workstation tools."
    }
    $currentBranch = (git rev-parse --abbrev-ref HEAD).Trim()
    if ($LASTEXITCODE -ne 0) { throw "Cannot resolve source branch." }
    $reviewedHead = (git rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0) { throw "Cannot resolve source revision." }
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
    if ($WithContainers) {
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
    $prUrl = $null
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

    if (!$prUrl) {
        $title = if ([string]::IsNullOrWhiteSpace($PrTitle)) { $Message } else { $PrTitle }
        $body = if ([string]::IsNullOrWhiteSpace($PrBody)) {
            "Local checks passed. Full CI on this revision is required before merge."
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
