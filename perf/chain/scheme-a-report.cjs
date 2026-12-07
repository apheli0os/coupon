const { readFileSync, statSync } = require('node:fs');
const { createHash } = require('node:crypto');
const { audit, millionScope, isId, maxLatencyMs, maxIssueOverrun, replayCount } = require('./scheme-a-evidence.cjs');

const count = value => Number.isSafeInteger(value) && value >= 0 ? value.toLocaleString('en-US') : 'unavailable';
const measure = value => Number.isFinite(value) && value >= 0 ? value.toFixed(2) : 'unavailable';

function render(evidence, exitCode, { historical = false, readErrors = [], winnerJournalValidated = false } = {}) {
  const assessment = audit(evidence, exitCode, { historical });
  const issues = [...readErrors, ...assessment.issues];
  if (assessment.million && !winnerJournalValidated) issues.push('External winner journal verification is incomplete');
  const passed = issues.length === 0;
  const status = passed ? (historical ? 'ARCHIVE CONSISTENT' : 'PASS') : 'INCOMPLETE OR FAILED';
  const lines = [assessment.million ? '# Scheme A isolated H million-buyer drill' : '# Scheme A isolated H benchmark', '', `**${status}**`, '',
    'Scope is one MySQL instance, one Redis instance and one Kafka broker in an isolated H topology. Production million-scale acceptance is unverified.', ''];
  if (assessment.million) lines.push('This drill measures one million buyers across a paced run. The ten-second production target is a separate gate.', '');
  if (evidence?.schemaVersion === 2 && evidence.storage) {
    const s = evidence.storage;
    lines.push(`Observed MySQL / Redis data volume peaks were ${measure(s.peakMysqlKiB / 1024)} / ${measure(s.peakRedisKiB / 1024)} MiB across ${count(s.samples)} samples. Minimum observed host disk space was ${measure(s.minimumDiskGiB)} GiB.`, '');
  }
  if (historical) {
    lines.push('Archived Phase 4 evidence uses its original aggregate receipt and stock fields. Current per-bucket order allocation checks require live evidence.', '');
  }
  lines.push(`Recorded runner exit code is ${exitCode ?? 'unavailable'}. Dispatch duration tolerance is ${maxIssueOverrun * 100}% of the planned span. ` +
    `Dispatch delay P99 is at most ${maxLatencyMs} ms. Overall, accepted and applicable sold-out HTTP P99 are below ${maxLatencyMs} ms.`, '');
  if (passed) {
    const exact = assessment.results.reduce((total, result) => total + result.verifiedReceipts, 0);
    const stampede = assessment.results.find(result => ['stampede', 'million'].includes(result.stage.name)).stage;
    const stages = assessment.million ? 'in the single-activity drill' : 'across the six measured stages';
    lines.push(`${count(exact)} receipts exactly matched MySQL rows ${stages}. ` +
      `${count(stampede.business['2004'])} buyers received the sold-out response. ` +
      `${count(stampede.replay.exact)} of ${count(stampede.replay.attempted)} sampled winners replayed their original receipt, and the post-replay snapshot reconciled.`, '');
  } else {
    lines.push(...issues.map(issue => `- ${issue}`), '');
    if (evidence?.stage1500Skipped?.reason === 'preceding_stage_failed') lines.push('The 1,500 QPS stage was skipped after the preceding stage failed.', '');
    if (evidence?.stage1500Skipped?.reason === 'insufficient_memory') lines.push('The 1,500 QPS stage was skipped at the memory reserve.', '');
  }
  if (assessment.million) {
    lines.push(`Preparation mode is ${['cold', 'warm'].includes(evidence.preparation) ? evidence.preparation : 'unrecorded'}.`, '');
    if (assessment.warmup?.length) {
      lines.push('Warmup used independent activities. Its traffic and orders are excluded from the million-buyer counts.', '',
        '| Warmup QPS | Sent / planned | Accepted | HTTP P99 ms |', '| ---: | ---: | ---: | ---: |');
      for (const { stage } of assessment.warmup) {
        lines.push(`| ${count(stage.qps)} | ${count(stage.sent)} / ${count(stage.count)} | ${count(stage.accepted)} | ${measure(stage.latency?.['99'])} |`);
      }
      lines.push('');
    }
    const measured = assessment.results[0]?.stage ?? evidence.activeStage;
    if (measured) {
      lines.push(`Client launch attempts / HTTP writes / completed are ${count(measured.issued)} / ${count(measured.sent)} / ${count(measured.completed)}. ` +
        `The client handed ${count(measured.firstSecondSent)} writes to the OS in the first second and ${count(measured.firstTenSecondsSent)} in the first 10 seconds. ` +
        `The last client write occurred at ${measure(measured.sentSeconds)} s.`, '',
      `Original idempotency keys matching Redis before / after replay are ${count(measured.reconciliation?.originalKeysMatched)} / ` +
        `${count(measured.afterReplay?.originalKeysMatched)}.`, '');
      if (measured.ingress) {
        lines.push(`Initial gateway limit / Kafka lag are ${count(measured.firstGatewaySample?.limit)} / ${count(measured.firstGatewaySample?.lag)}. ` +
          `Gateway concurrency / backlog counter deltas are ${count(measured.gatewayRejections?.delta?.concurrency)} / ` +
          `${count(measured.gatewayRejections?.delta?.backlog)}.`, '');
      }
      if (Array.isArray(measured.ingress?.windows)) {
        lines.push('| Window | Client writes | Accepted | Sold out | Other outcomes by class |', '| --- | ---: | ---: | ---: | --- |');
        for (const window of measured.ingress.windows.filter(item => item && Number.isFinite(item.fromMs))) {
          const counts = window.resultsByDispatch ?? {};
          const other = Object.entries(counts).filter(([kind]) => /^[a-z_0-9]+$/.test(kind) && !['accepted', 'sold_out'].includes(kind))
            .map(([kind, total]) => `${kind}=${count(total)}`).join(', ');
          const label = Number.isFinite(window.toMs) ? `${window.fromMs / 1000}–${window.toMs / 1000} s` : `${window.fromMs / 1000} s onward`;
          lines.push(`| ${label} | ${count(window.sent)} | ${count(counts.accepted ?? 0)} | ${count(counts.sold_out ?? 0)} | ${other || '—'} |`);
        }
        lines.push('');
      }
      if (measured.ingress?.first && typeof measured.ingress.first === 'object') {
        const samples = Object.entries(measured.ingress.first).filter(([kind, sample]) => /^[a-z_0-9]+$/.test(kind) && sample);
        if (samples.length) {
          lines.push('| First observed outcome by class | Dispatch ms | Completion ms | HTTP / business code | Retry after 1 s | Reused socket |',
            '| --- | ---: | ---: | ---: | --- | --- |');
          for (const [kind, sample] of samples) {
            lines.push(`| ${kind} | ${measure(sample.dispatchedMs)} | ${measure(sample.completedMs)} | ${count(sample.status)} / ` +
              `${count(sample.code)} | ${sample.retryAfterOne === true ? 'yes' : 'no'} | ${sample.reusedSocket === true ? 'yes' : 'no'} |`);
          }
          lines.push('');
        }
      }
    }
  }
  lines.push('| Stage | Planned / issued | Accepted | Observed exact SQL matches | Sold-out responses | Accepted TPS | Dispatch P99 ms | HTTP P99 ms |',
    '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |');
  for (const { stage, acceptedTps } of assessment.results) {
    const soldOut = !['stampede', 'million'].includes(stage.name) && stage.business?.['2004'] === undefined ? 'n/a' : count(stage.business?.['2004']);
    lines.push(`| ${stage.name} | ${count(stage.count)} / ${count(stage.issued)} | ${count(stage.accepted)} | ${count(stage.reconciliation?.exactReceipts)} | ` +
      `${soldOut} | ${measure(acceptedTps)} | ${measure(stage.schedulerDelay?.['99'])} | ${measure(stage.latency?.['99'])} |`);
  }
  const stampede = assessment.results.find(result => ['stampede', 'million'].includes(result.stage.name))?.stage;
  lines.push('', '| Snapshot | SQL orders / sold | Redis bucket sum | Due reservations | Kafka order / sold lag | DLQ |',
    '| --- | ---: | ---: | ---: | ---: | ---: |');
  const snapshots = assessment.results.map(({ stage }) => [stage.name, stage.reconciliation]);
  if (stampede) snapshots.push([`${stampede.name} after replay`, stampede.afterReplay]);
  for (const [title, snapshot] of snapshots) {
    lines.push(`| ${title} | ${count(snapshot?.orderCount)} / ${count(snapshot?.soldCount)} | ${count(snapshot?.redisStock)} | ` +
      `${count(snapshot?.due)} | ${count(snapshot?.orderLag)} / ${count(snapshot?.soldLag)} | ${count(snapshot?.dlq)} |`);
  }
  if (stampede) {
    lines.push('', `Receipt replay exact / attempted is ${count(stampede.replay?.exact)} / ${count(stampede.replay?.attempted)} (${replayCount} planned). ` +
      `Observed exact SQL matches before / after replay are ${count(stampede.reconciliation?.exactReceipts)} / ${count(stampede.afterReplay?.exactReceipts)}.`);
  }
  return { passed, markdown: lines.join('\n') + '\n' };
}

function validateWinnerJournal(file, evidence) {
  if (statSync(file).size > 2 * 1024 ** 2) throw new Error('Winner journal exceeds its size budget');
  const bytes = readFileSync(file);
  if (createHash('sha256').update(bytes).digest('hex') !== evidence.winnerJournal?.sha256) throw new Error('Winner journal digest mismatch');
  if (bytes.at(-1) !== 10) throw new Error('Winner journal has an incomplete final row');
  const rows = bytes.toString('utf8').slice(0, -1).split('\n');
  if (rows.length !== evidence.winnerJournal.rows) throw new Error('Winner journal row count mismatch');
  const stage = evidence.stages?.[0];
  const buyers = new Set();
  const orders = new Set();
  for (const line of rows) {
    const { user, key, order } = JSON.parse(line);
    if (!Number.isSafeInteger(user) || !(user >= stage?.firstBuyer && user <= stage?.lastBuyer) ||
        key !== `phase4-${user}` || !isId(order) || buyers.has(user) || orders.has(order)) {
      throw new Error('Winner journal contains missing, out-of-range or duplicate identities');
    }
    buyers.add(user);
    orders.add(order);
  }
}

function run(args) {
  const historical = args[0] === '--historical';
  const files = historical ? args.slice(1) : args;
  if (files.length < 2 || files.length > (historical ? 2 : 3) || files.some(file => file.startsWith('--'))) {
    console.error('Usage: node perf/chain/scheme-a-report.cjs [--historical] <benchmark.json> <runner.exit> [winners.jsonl]');
    return 1;
  }
  const readErrors = [];
  let winnerJournalValidated = false;
  let evidence;
  let exitCode;
  try {
    evidence = JSON.parse(readFileSync(files[0], 'utf8').replace(/^\uFEFF/, ''));
  } catch {
    readErrors.push('Benchmark JSON is missing or invalid');
  }
  try {
    const bytes = readFileSync(files[1]);
    const encoding = bytes[0] === 0xff && bytes[1] === 0xfe ? 'utf16le' : 'utf8';
    const raw = bytes.toString(encoding).trim();
    if (!/^\d{1,10}$/.test(raw)) throw new Error('Invalid exit code');
    exitCode = Number(raw);
  } catch {
    readErrors.push('Runner exit file is missing or invalid');
  }
  if (evidence?.scope === millionScope && !historical) {
    try {
      if (!files[2]) throw new Error('Missing winner journal');
      validateWinnerJournal(files[2], evidence);
      winnerJournalValidated = true;
    } catch {
      readErrors.push('Winner journal is missing, malformed or does not match the recorded digest and identities');
    }
  } else if (files.length === 3 && evidence) {
    readErrors.push('A winner journal belongs to the million-buyer mode');
  }
  const report = render(evidence, exitCode, { historical, readErrors, winnerJournalValidated });
  process.stdout.write(report.markdown);
  return report.passed ? 0 : 1;
}

if (require.main === module) process.exitCode = run(process.argv.slice(2));

module.exports = { render, validateWinnerJournal };
