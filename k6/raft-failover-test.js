// Sustained reservation load while an operator removes the current Raft leader.
//
// Run with 100 VUs and provide direct URLs to all three inventory replicas in
// REPLICA_URLS, plus INVENTORY_URL for the load-balanced inventory Service.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const REPLICA_URLS = (__ENV.REPLICA_URLS || '').split(',').map((url) => url.trim()).filter(Boolean);
const EVENT_ID = __ENV.EVENT_ID || 'evt-k6-raft';
const VUS = Number(__ENV.VUS) || 100;
const DURATION = __ENV.DURATION || '120s';
const REQUEST_TIMEOUT = __ENV.REQUEST_TIMEOUT || '15s';

const reservationSuccesses = new Counter('raft_reservations_success');
const reservationRejections = new Counter('raft_reservations_rejected');
const reservationErrors = new Counter('raft_reservation_errors');
const failoverRequests = new Counter('raft_failover_requests');
const failoverErrors = new Counter('raft_failover_errors');
const observedElections = new Counter('raft_observed_elections');
const electionWindow = new Trend('raft_election_window_ms', true);
const clientRecoveryWindow = new Trend('raft_client_recovery_ms', true);
const reservationStartTimes = new Trend('raft_reservation_start_epoch_ms');
const reservationErrorStartTimes = new Trend('raft_reservation_error_start_epoch_ms');
const electionStartTimes = new Trend('raft_election_start_epoch_ms');
const electionEndTimes = new Trend('raft_election_end_epoch_ms');
const overbookingViolations = new Counter('raft_overbooking_violations');
const consistencyViolations = new Counter('raft_consistency_violations');

export const options = {
  scenarios: {
    reservations: {
      executor: 'constant-vus',
      vus: VUS,
      duration: DURATION,
      exec: 'reserveTickets',
    },
    leaderObserver: {
      executor: 'constant-vus',
      vus: 1,
      duration: DURATION,
      exec: 'observeLeader',
    },
  },
  thresholds: {
    raft_overbooking_violations: ['count==0'],
    raft_consistency_violations: ['count==0'],
    raft_observed_elections: ['count>0'],
  },
};

function getStock(baseUrl) {
  const response = http.get(`${baseUrl}/inventory/${EVENT_ID}`, { timeout: REQUEST_TIMEOUT });
  if (response.status !== 200)
    return null;

  try {
    return response.json();
  } catch (error) {
    return null;
  }
}

function getRaftMetrics(baseUrl) {
  const response = http.get(`${baseUrl}/metrics`, { timeout: '2s' });
  if (response.status !== 200)
    return null;

  const isLeader = response.body.match(/^raft_is_leader\{node_id="([^"]+)"\}\s+([0-9.eE+-]+)/m);
  const commitIndex = response.body.match(/^raft_commit_index\{node_id="([^"]+)"\}\s+([0-9.eE+-]+)/m);
  const term = response.body.match(/^raft_current_term\{node_id="([^"]+)"\}\s+([0-9.eE+-]+)/m);

  if (!isLeader || !commitIndex || !term)
    return null;

  return {
    nodeId: isLeader[1],
    isLeader: Number(isLeader[2]) === 1,
    commitIndex: Number(commitIndex[2]),
    term: Number(term[2]),
  };
}

function readReplicas() {
  const replicas = [];

  for (let index = 0; index < REPLICA_URLS.length; index += 1) {
    const stock = getStock(REPLICA_URLS[index]);
    const raft = stock ? getRaftMetrics(REPLICA_URLS[index]) : null;
    if (stock && raft) replicas.push({ url: REPLICA_URLS[index], stock, raft });
  }

  return replicas;
}

export function setup() {
  if (REPLICA_URLS.length !== 3)
    throw new Error('REPLICA_URLS must contain direct URLs to all three Raft replicas');

  const replicas = readReplicas();
  if (replicas.length !== 3)
    throw new Error(`Expected all three replicas to be readable before the test; got ${replicas.length}`);

  const leaders = replicas.filter((replica) => replica.raft.isLeader);
  if (leaders.length !== 1)
    throw new Error(`Expected exactly one Raft leader before the test; got ${leaders.length}`);

  const firstStock = replicas[0].stock;
  const initialStockMatches = replicas.every((replica) =>
    replica.stock.event_id === EVENT_ID
      && replica.stock.total_tickets === firstStock.total_tickets
      && replica.stock.available_tickets === firstStock.available_tickets
      && replica.stock.available_tickets >= 0);

  if (!initialStockMatches)
    throw new Error('Inventory stock differs between replicas or is invalid before the test');

  const runId = `${Date.now()}-${Math.floor(Math.random() * 1000000)}`;
  console.log(`Baseline leader node_id=${leaders[0].raft.nodeId}, term=${leaders[0].raft.term}`);
  console.log(`Starting ${VUS} VUs for ${DURATION}; event=${EVENT_ID}, available=${firstStock.available_tickets}`);

  return { runId, previousLeader: leaders[0].raft.nodeId };
}

export function reserveTickets(data) {
  const body = JSON.stringify({
    event_id: EVENT_ID,
    order_id: `k6-raft-${data.runId}-${__VU}-${__ITER}`,
    quantity: 1,
  });

  const requestStartedAt = Date.now();
  reservationStartTimes.add(requestStartedAt);
  const response = http.post(`${INVENTORY_URL}/inventory/reserve`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: REQUEST_TIMEOUT,
    tags: { name: 'POST /inventory/reserve' },
    responseCallback: http.expectedStatuses(201, 409),
  });
  let responseBody = {};
  try {
    const parsed = response.json();
    responseBody = parsed && typeof parsed === 'object' ? parsed : {};
  } catch (error) {
    responseBody = {};
  }
  const observedAt = Date.now();

  const isSuccess = response.status === 201;
  const isOutOfStock = response.status === 409 && responseBody.code === 'OUT_OF_STOCK';
  const isExpected = isSuccess || isOutOfStock;
  const recovering = data.failoverStartedAt !== undefined;
  if (recovering) {
    failoverRequests.add(1);
    if (!isExpected) failoverErrors.add(1);
  }

  if (!isExpected) {
    reservationErrorStartTimes.add(requestStartedAt);
    if (!recovering) {
      data.failoverStartedAt = observedAt;
      failoverRequests.add(1);
      failoverErrors.add(1);
    }
    reservationErrors.add(1);
    return;
  }

  if (data.failoverStartedAt !== undefined) {
    clientRecoveryWindow.add(observedAt - data.failoverStartedAt);
    delete data.failoverStartedAt;
  }

  const available = responseBody.available_tickets;
  if (!Number.isInteger(available) || available < 0)
    overbookingViolations.add(1);

  if (isSuccess) {
    reservationSuccesses.add(1);
    check(response, { 'reservation response has nonnegative stock': () => Number.isInteger(available) && available >= 0 });
    return;
  }

  reservationRejections.add(1);
  check(response, { 'out-of-stock response has nonnegative stock': () => Number.isInteger(available) && available >= 0 });
}

export function observeLeader(data) {
  const replicas = [];
  for (const url of REPLICA_URLS) {
    const raft = getRaftMetrics(url);
    if (raft) replicas.push(raft);
  }

  const leaders = replicas.filter((raft) => raft.isLeader);
  const now = Date.now();

  if (leaders.length === 0) {
    if (data.electionStartedAt === undefined)
      data.electionStartedAt = data.lastPollAt || now;
  } else if (leaders.length > 1) {
    console.error(`Observed ${leaders.length} Raft leaders at the same time`);
  } else {
    const newLeader = leaders[0].nodeId;
    if (data.electionStartedAt !== undefined) {
      const duration = now - data.electionStartedAt;
      electionWindow.add(duration);
      observedElections.add(1);
      electionStartTimes.add(data.electionStartedAt);
      electionEndTimes.add(now);
      console.log(`Raft leader changed to node_id=${newLeader}; observed election window=${duration}ms`);
      data.previousLeader = newLeader;
      delete data.electionStartedAt;
    } else if (newLeader !== data.previousLeader) {
      const electionStartedAt = data.lastPollAt || now;
      const duration = now - electionStartedAt;
      electionWindow.add(duration);
      observedElections.add(1);
      electionStartTimes.add(electionStartedAt);
      electionEndTimes.add(now);
      console.log(`Raft leader changed from node_id=${data.previousLeader} to node_id=${newLeader}; observed election window<=${duration}ms`);
      data.previousLeader = newLeader;
    }
  }

  data.lastPollAt = now;
  sleep(0.2);
}

export function teardown() {
  const replicas = readReplicas();

  if (replicas.length < 2) {
    consistencyViolations.add(1);
    console.error(`Consistency check failed: only ${replicas.length} replica(s) are readable`);
    return;
  }

  const reference = replicas[0];
  for (const replica of replicas) {
    const stockMatches = replica.stock.event_id === EVENT_ID
      && replica.stock.total_tickets === reference.stock.total_tickets
      && replica.stock.available_tickets === reference.stock.available_tickets;
    const logMatches = replica.raft.commitIndex === reference.raft.commitIndex;
    const stockIsValid = replica.stock.available_tickets >= 0
      && replica.stock.available_tickets <= replica.stock.total_tickets;

    if (!stockIsValid) {
      overbookingViolations.add(1);
      console.error(`Overbooking check failed on node_id=${replica.raft.nodeId}: ${replica.stock.available_tickets}/${replica.stock.total_tickets}`);
    }

    if (!stockMatches || !logMatches) {
      consistencyViolations.add(1);
      console.error(`Replica mismatch on node_id=${replica.raft.nodeId}: stock=${replica.stock.available_tickets}, commit_index=${replica.raft.commitIndex}; reference stock=${reference.stock.available_tickets}, commit_index=${reference.raft.commitIndex}`);
    }
  }

  console.log(`Final state: ${replicas.length} readable replicas, available=${reference.stock.available_tickets}/${reference.stock.total_tickets}, commit_index=${reference.raft.commitIndex}`);
}

export function handleSummary(data) {
  const count = (name) => {
    const metric = data.metrics[name];
    return metric && metric.values ? metric.values.count || 0 : 0;
  };
  const electionMetric = data.metrics.raft_election_window_ms;
  const recoveryMetric = data.metrics.raft_client_recovery_ms;
  const election = electionMetric ? electionMetric.values : {};
  const clientRecovery = recoveryMetric ? recoveryMetric.values : {};
  const failoverRequestCount = count('raft_failover_requests');
  const failoverErrorCount = count('raft_failover_errors');

  const report = {
    reservations: {
      successful: count('raft_reservations_success'),
      rejectedOutOfStock: count('raft_reservations_rejected'),
      errors: count('raft_reservation_errors'),
    },
    failover: {
      observedElectionWindows: count('raft_observed_elections'),
      electionWindowMs: election,
      clientRecoveryWindowMs: clientRecovery,
      requestsDuringObservedRecovery: failoverRequestCount,
      errorsDuringObservedRecovery: failoverErrorCount,
      clientRecoveryErrorRate: failoverRequestCount
        ? failoverErrorCount / failoverRequestCount
        : null,
    },
    consistency: {
      overbookingViolations: count('raft_overbooking_violations'),
      replicaMismatches: count('raft_consistency_violations'),
    },
  };

  return { stdout: `${JSON.stringify(report, null, 2)}\n` };
}
