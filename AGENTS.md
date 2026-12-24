# Repository Automation Contract (mall-coupon-platform)

## 1. Mandatory Verification Before Commit
- For a reviewed feature branch run `python -B scripts/verify_changed.py` before committing or opening a PR. Keep the content scan, protocol mapping check, container boundary checks, and checks selected from the working diff. Reuse only successful local results with matching inputs. Run with `--fresh` to force execution.
- Full verification is required on the current PR revision before merge. The required GitHub Actions checks are unit-and-static, integration-test, formal-tla, frontend-build, secret-scan and high-risk-gate. Never accept a green result for another revision. PR approval rules remain unchanged.
- The default publication path checks branch protection before committing and uses the incremental verifier. Use `-FullLocal` to run the complete offline gate when requested. The standalone scripts/verify-all.ps1 and scripts/verify-all.sh remain available. Local results cannot replace required CI checks.
- Before shipping, run an internal adversarial self-review (`thermos`, `blast-radius`, and `no-comments`) on the working diff and resolve confirmed issues.
- Any modification to distributed concurrency, state machines, Lua scripts, Kafka producers/consumers, or lifecycle jobs must update the corresponding model in `formal/models/*.tla` and pass the full verify-tla check in CI before merge.

## 2. Zero-Comment Code Standard
- Do not add explanatory or narrating comments (`//`, `/* */`, `/** */`, `#`, `--`) in new or modified source, test, SQL, script, CI, or config files.
- Express intent through clear class/method/variable names and small single-purpose functions.

## 3. WSL2 Disk-I/O & Container Hygiene
- Never start local Docker Desktop or run local Testcontainers unless the user explicitly asks or `-WithContainers` is passed.
- Local `scripts/verify-all.ps1` runs zero-container checks by default (`unit + ArchUnit + Checkstyle + SpotBugs + IT compile + TLA+ + frontend build`) and delegates `*IT.java` container execution to GitHub Actions Ubuntu runners.
- All Testcontainers `*IT.java` classes must:
  - Reuse singleton containers per JVM (`static` lifecycle + `forkCount=1`, `reuseForks=true`).
  - Back MySQL `/var/lib/mysql` and Kafka `/tmp/kraft-combined-logs` with `tmpfs` (`mode=1777`) and disable binary logging / doublewrite / Redis RDB+AOF persistence.
  - Never bind-mount Windows host paths (`D:\...`) into containers.

## 4. Branch, PR & Auto-Merge Workflow
- Never commit directly or force-push to `main` / `master`.
- Never use `--no-verify` or bypass hooks/gates.
- Preserve the reviewed source snapshot through staging and commit. Refuse to publish a mixed development checkout. Use `-NoAutoMerge` when the owner requests a review hold.
- Use `scripts/ai-ship.ps1 -Branch "ai/<slug>" -Message "<commit message>"` to verify, branch off `main`, commit, push, open a PR, and enable squash auto-merge.

## 5. High-Risk Change Policy
- Changes touching any of these paths trigger CI `high-risk-gate` and require manual approval via the PR label `approved-high-risk`:
  - `sql/**`
  - `**/db/migration/**`
  - `.github/**`
  - `AGENTS.md`
  - `config/checkstyle/**`
  - `config/spotbugs/**`
- When modifying a high-risk path, clearly explain the schema/gate impact in the PR description and wait for the owner to add `approved-high-risk`.

## 6. Keep private material outside the repository

- GitHub is public. Publish only project source, tests, configuration, build and deployment tools, and technical documentation or sanitized evidence directly needed to operate, validate or maintain this project.
- Keep personal preparation, job searches, CVs, recruiting notes, question banks, recordings, transcripts, personal checklists and study guides outside every Git working tree. This applies to agents, humans, drafts, branches, commit messages, issues, PR text, attachments and CI artifacts.
- Never add private material to README, docs, code examples, reports or comments. For mixed material, preserve the original locally and publish only the project-specific engineering content. Never publish local paths, account details, secrets, database dumps or raw logs.
- Before committing or pushing, inspect the complete file list and diff including untracked files, run `python -B scripts/check_project_content.py`, review the staged snapshot with `--staged`, and check outgoing commits with `--outgoing`. Use `scripts/ai-ship.ps1` for delivery. Never force-add ignored personal files. Automated checks supplement human review.
- If private material has already been published, preserve a verified local copy, remove public references in an isolated change, and report historical exposure to the owner. Do not rewrite shared history or change repository visibility without explicit owner approval.
