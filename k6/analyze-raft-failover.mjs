import fs from 'node:fs';

const file = process.argv[2];

if (!file) {
  throw new Error('Usage: node k6/analyze-raft-failover.mjs <k6-json-output>');
}

const metrics = {
  raft_reservation_start_epoch_ms: [],
  raft_reservation_error_start_epoch_ms: [],
  raft_election_start_epoch_ms: [],
  raft_election_end_epoch_ms: [],
};

for (const [index, line] of fs.readFileSync(file, 'utf8').split(/\r?\n/).entries()) {
  if (!line.trim()) continue;

  let point;
  try {
    point = JSON.parse(line);
  } catch (error) {
    throw new Error(`Invalid JSON on line ${index + 1}: ${error.message}`);
  }

  if (point.type !== 'Point' || !Object.hasOwn(metrics, point.metric)) continue;

  const value = Number(point.data?.value);
  if (!Number.isFinite(value)) {
    throw new Error(`Invalid value for ${point.metric} on line ${index + 1}`);
  }
  metrics[point.metric].push(value);
}

const starts = metrics.raft_election_start_epoch_ms.sort((a, b) => a - b);
const ends = metrics.raft_election_end_epoch_ms.sort((a, b) => a - b);

if (starts.length === 0 || starts.length !== ends.length) {
  throw new Error(`Expected matching election markers; found ${starts.length} starts and ${ends.length} ends`);
}

const windows = [];
for (let index = 0; index < starts.length; index += 1) {
  if (ends[index] < starts[index]) {
    throw new Error(`Election end precedes start for window ${index + 1}`);
  }

  const previous = windows[windows.length - 1];
  if (previous && starts[index] <= previous.end) {
    previous.end = Math.max(previous.end, ends[index]);
  } else {
    windows.push({ start: starts[index], end: ends[index] });
  }
}

const inElectionWindow = (timestamp) =>
  windows.some(({ start, end }) => timestamp >= start && timestamp <= end);

const requests = metrics.raft_reservation_start_epoch_ms.filter(inElectionWindow).length;
const errors = metrics.raft_reservation_error_start_epoch_ms.filter(inElectionWindow).length;

console.log(JSON.stringify({
  electionWindows: windows.map(({ start, end }) => ({
    startEpochMs: start,
    endEpochMs: end,
    durationMs: end - start,
  })),
  reservationRequestsDuringElections: requests,
  reservationErrorsDuringElections: errors,
  temporaryErrorRate: requests ? errors / requests : null,
}, null, 2));
