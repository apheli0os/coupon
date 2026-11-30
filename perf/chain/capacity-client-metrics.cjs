const { monitorEventLoopDelay, performance } = require('node:perf_hooks');

const resolutionMs = 20;
const seconds = (milliseconds) => +(milliseconds / 1000).toFixed(3);

function usage(start, end, milliseconds, delay) {
  const microseconds = end.user - start.user + end.system - start.system;
  const samples = delay.count;
  return {
    process_cpu_pct: milliseconds > 0 ? +(microseconds / milliseconds / 10).toFixed(2) : null,
    event_loop_delay_samples: samples,
    event_loop_delay_p99_ms: samples ? +(delay.percentile(99) / 1e6).toFixed(2) : null,
    event_loop_delay_max_ms: samples ? +(delay.max / 1e6).toFixed(2) : null,
  };
}

function startClientMetrics(rate, planned, snapshot, windowMs = 5000) {
  const stageDelay = monitorEventLoopDelay({ resolution: resolutionMs });
  const windowDelay = monitorEventLoopDelay({ resolution: resolutionMs });
  const windows = [];
  const start = performance.now();
  const startCpu = process.cpuUsage();
  let previous = { elapsed: 0, cpu: startCpu, planned: 0, scheduled: 0, launched: 0 };
  let windowPeak = 0;
  stageDelay.enable();
  windowDelay.enable();

  function collect(at) {
    const elapsed = at - start;
    const cpu = process.cpuUsage();
    const { scheduled, skipped, active } = snapshot();
    const launched = scheduled - skipped;
    const plannedSoFar = Math.min(planned, Math.floor(elapsed * rate / 1000));
    if (elapsed > previous.elapsed) {
      windows.push({
        from_s: seconds(previous.elapsed),
        to_s: seconds(elapsed),
        planned: plannedSoFar - previous.planned,
        scheduled: scheduled - previous.scheduled,
        launched: launched - previous.launched,
        max_client_inflight: windowPeak,
        ...usage(previous.cpu, cpu, elapsed - previous.elapsed, windowDelay),
      });
      previous = { elapsed, cpu, planned: plannedSoFar, scheduled, launched };
      windowDelay.reset();
      windowPeak = active;
    }
    return { elapsed, cpu, launched };
  }

  const timer = setInterval(() => collect(performance.now()), windowMs);
  timer.unref();

  return {
    start,
    markInflight: (active) => { windowPeak = Math.max(windowPeak, active); },
    finish(at) {
      const { elapsed, cpu, launched } = collect(at);
      return {
        window_s: windowMs / 1000,
        event_loop_delay_resolution_ms: resolutionMs,
        launched,
        ...usage(startCpu, cpu, elapsed, stageDelay),
        windows,
      };
    },
    close() {
      clearInterval(timer);
      windowDelay.disable();
      stageDelay.disable();
    },
  };
}

module.exports = { startClientMetrics };
