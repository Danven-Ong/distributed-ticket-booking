// Customers looking around: the event list, then one event's seats and live availability.
// Visits arrive at a fixed rate whether or not earlier ones have finished, so a slow system cannot slow the test down.
import http from 'k6/http';
import { check } from 'k6';

const API = `${__ENV.BASE_URL}/api/v1`;
const EVENTS = Number(__ENV.EVENTS);
const PAGES = ['events', 'seats', 'availability'];

/** STAGES is "name:perSecond:seconds,...", played one after another; a stage called warmup is not reported. */
export function stages(text) {
  let start = 0;
  return text.split(',').map((part) => {
    const [name, rate, seconds] = part.split(':');
    const stage = { name, rate: Number(rate), seconds: Number(seconds), start };
    start += stage.seconds;
    return stage;
  });
}

/** One k6 scenario that starts new iterations at the stage's rate; a missing free VU shows up as a dropped iteration. */
export function arrivals(stage, exec, secondsPerIteration, maxVUs) {
  const wanted = Math.ceil(stage.rate * secondsPerIteration) + 5;
  return {
    executor: 'constant-arrival-rate',
    exec,
    rate: Math.round(stage.rate * 60),
    timeUnit: '1m',
    duration: `${stage.seconds}s`,
    startTime: `${stage.start}s`,
    preAllocatedVUs: Math.min(wanted, maxVUs),
    maxVUs,
    gracefulStop: '330s',
    tags: { stage: stage.name },
  };
}

/** k6 only summarises a tag combination that has a threshold, so these always-true ones ask for the breakdown. */
export function breakdown(browseStages) {
  const thresholds = {};
  for (const stage of browseStages) {
    for (const page of PAGES) {
      thresholds[`http_req_duration{stage:${stage.name},name:${page}}`] = ['max>=0'];
      thresholds[`http_req_failed{stage:${stage.name},name:${page}}`] = ['rate>=0'];
    }
  }
  return thresholds;
}

export function eventId(number) {
  return `10000000-0000-0000-0000-${String(number).padStart(12, '0')}`;
}

export function visit() {
  const get = (name, path) =>
    check(http.get(`${API}${path}`, { tags: { name }, timeout: '20s' }), { [`${name} is 200`]: (r) => r.status === 200 });
  const event = eventId(1 + Math.floor(Math.random() * EVENTS));
  get('events', '/events?limit=20');
  get('seats', `/events/${event}/seats`);
  get('availability', `/events/${event}/availability`);
}

export function summary(data) {
  return { [`${__ENV.RESULTS}/k6-summary.json`]: JSON.stringify(data.metrics), stdout: '' };
}

const own = __ENV.SCRIPT === 'browse' ? stages(__ENV.STAGES) : [];
export const options = {
  scenarios: Object.fromEntries(own.map((s) => [s.name, arrivals(s, 'visit', 1, Number(__ENV.MAX_VUS))])),
  thresholds: breakdown(own),
  summaryTrendStats: ['count', 'avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};
export const handleSummary = summary;
