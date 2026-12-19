// Customers buying tickets: hold two seats, check out, wait until confirmed. Every tenth one then cancels and waits for
// the refund. "202 accepted" is recorded separately from "confirmed": only the second is a finished purchase.
// Each purchase gets its own seats, so nobody competes for the same seat. One JSON line per purchase goes to the log.
import http from 'k6/http';
import { sleep } from 'k6';
import exec from 'k6/execution';
import { arrivals, breakdown, eventId, stages, summary, visit } from './browse.js';

export { visit };
export const handleSummary = summary;

const API = `${__ENV.BASE_URL}/api/v1`;
const EVENTS = Number(__ENV.EVENTS);
const SEATS = Number(__ENV.SEATS);
const ACCOUNTS = Number(__ENV.ACCOUNTS);
const FIRST = Number(__ENV.FIRST_PURCHASE);
const CANCEL_EVERY = 10;
const PATIENCE_MS = 180000;
const PENDING = ['PAYMENT_PENDING', 'FINALIZATION_PENDING', 'REFUND_PENDING', 'REFUND_REQUIRED'];

const plan = stages(__ENV.STAGES);
let first = FIRST;
for (const stage of plan) {
  stage.first = first;
  first += Math.ceil(stage.rate * stage.seconds) + 2;
}
const browsing = __ENV.BROWSE_STAGES ? stages(__ENV.BROWSE_STAGES) : [];

export const options = {
  setupTimeout: '5m',
  scenarios: Object.fromEntries([
    ...plan.map((s) => [s.name, arrivals(s, 'purchase', Math.max(30, s.seconds * 0.6), Number(__ENV.MAX_VUS))]),
    ...browsing.map((s) => [`browse_${s.name}`, arrivals(s, 'visit', 1, Number(__ENV.MAX_VUS))]),
  ]),
  thresholds: breakdown(browsing),
  summaryTrendStats: ['count', 'avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

/** Logs every account in before the clock starts: password hashing is slow on purpose and is not what we measure. */
export function setup() {
  const sessions = [];
  const form = { 'Content-Type': 'application/x-www-form-urlencoded' };
  for (let start = 1; start <= ACCOUNTS; start += 10) {
    const names = [];
    for (let a = start; a < start + 10 && a <= ACCOUNTS; a++) names.push(`load_${a}`);
    const jars = names.map(() => new http.CookieJar());
    const csrf = () => http.batch(names.map((_, i) => ['GET', `${API}/auth/csrf`, null, { jar: jars[i] }])).map(json);
    const before = csrf();
    const logins = http.batch(names.map((name, i) => [
      'POST', `${API}/auth/login`, { username: name, password: 'demo-password' },
      { jar: jars[i], headers: { ...form, [before[i].headerName]: before[i].token } },
    ]));
    logins.forEach(json);
    csrf().forEach((token, i) => {
      const cookie = jars[i].cookiesForURL(`${API}/`).SESSION;
      if (!cookie) throw new Error('No session cookie: is Booking running with the demo profile?');
      sessions.push({ Cookie: `SESSION=${cookie[0]}`, [token.headerName]: token.token });
    });
  }
  return sessions;
}

function json(response) {
  if (response.status < 200 || response.status > 299) {
    throw new Error(`${response.request.method} ${response.request.url} -> ${response.status || response.error_code}`);
  }
  return response.json();
}

export function purchase(sessions) {
  const stage = plan.find((s) => s.name === exec.scenario.name);
  const number = stage.first + exec.scenario.iterationInTest;
  const session = sessions[number % ACCOUNTS];
  const started = Date.now();
  const since = () => Date.now() - started;
  const record = { stage: stage.name, number, startedAt: started, outcome: 'ERROR', pollErrors: 0 };

  const post = (name, path, body) => json(http.post(`${API}${path}`, body && JSON.stringify(body), {
    headers: { ...session, 'Content-Type': 'application/json', 'Idempotency-Key': `load-${number}-${name}` },
    tags: { name }, timeout: '30s',
  }));
  // Asks twice a second at first, then every two seconds, like a page that backs off.
  const waitFor = (name, path, done) => {
    for (let asked = 0; since() < record.deadline; asked++) {
      sleep(asked < 10 ? 0.5 : 2);
      const response = http.get(`${API}${path}`, { headers: session, tags: { name }, timeout: '10s' });
      if (response.status !== 200) {
        record.pollErrors++;
        record.lastPollError = response.status || response.error_code;
      } else if (done(response.json())) {
        return response.json();
      }
    }
    throw new Error(`timed out waiting for ${name}`);
  };

  try {
    const event = 1 + (number % EVENTS);
    const seat = 1 + 2 * Math.floor(number / EVENTS);
    if (seat + 1 > SEATS) {
      record.outcome = 'NO_SEATS_LEFT';
      return;
    }
    record.deadline = PATIENCE_MS;
    const seatId = (n) => `20000000-0000-0000-${String(event).padStart(4, '0')}-${String(n).padStart(12, '0')}`;
    let hold = post('hold', '/holds', { occurrenceId: eventId(event), seatIds: [seatId(seat), seatId(seat + 1)] });
    record.acceptedMs = since();
    hold = waitFor('hold_status', `/holds/${hold.id}`, (h) => h.creationStatus !== 'PENDING');
    record.holdMs = since();
    if (hold.creationStatus !== 'ACCEPTED') {
      record.outcome = `HOLD_${hold.creationStatus}`;
      record.reason = hold.reason;
      return;
    }
    const checkout = post('checkout', '/checkouts', { holdId: hold.id });
    const final = waitFor('checkout_status', `/checkouts/${checkout.id}`, (c) => !PENDING.includes(c.status));
    record.finishedMs = since();
    record.outcome = final.status;
    if (final.status !== 'CONFIRMED' || number % CANCEL_EVERY !== 0) return;

    const cancelStarted = since();
    record.deadline = cancelStarted + 120000;
    record.cancel = 'ERROR';
    post('cancel', `/bookings/${final.bookingId}/cancellation`, null);
    const refunded = (b) => b.status === 'CANCELLED' && b.cancellation.refund.status === 'REFUNDED';
    waitFor('booking_status', `/bookings/${final.bookingId}`, refunded);
    record.cancel = 'REFUNDED';
    record.refundMs = since() - cancelStarted;
  } catch (failure) {
    record.error = String(failure.message || failure).replace(/[0-9a-f-]{36}/g, '{id}');
    if (record.error.startsWith('timed out')) record[record.cancel ? 'cancel' : 'outcome'] = 'TIMED_OUT';
  } finally {
    delete record.deadline;
    console.log(JSON.stringify(record));
  }
}
