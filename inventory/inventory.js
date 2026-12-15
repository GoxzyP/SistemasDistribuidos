//argo deployment test

// ===========================================================================
// Inventory service for TicketMEI
// ===========================================================================
//
// Keeps the ticket stock of every event (inventory_db, in memory like the
// other services) and lets the Order service reserve tickets before the
// payment and release them again when the payment fails. These two calls are
// the first step and the compensating transaction of the checkout Saga.
//
// Endpoints
// ---------
// POST /inventory/reserve
//     Reserve tickets. Body (JSON):
//       { "event_id": "evt-101", "order_id": "<id>", "quantity": 2 }
//     Responses: 201 (reserved), 200 (this order already reserved the same
//                tickets, nothing changes), 400 (invalid body), 404 (unknown
//                event), 409 (not enough tickets, or the order id was used
//                for another reservation).
// POST /inventory/release
//     Give the tickets of a reservation back (Saga compensation). Body (JSON):
//       { "order_id": "<id>" }
//     Responses: 200 (released, or already released), 400 (invalid body),
//                404 (no reservation for that order).
// GET /inventory/:event_id
//     Return the stock of an event, or 404 if it does not exist.
// POST /inventory/stock
//     Create an event stock or reset an existing one. Body (JSON):
//       { "event_id": "evt-101", "total_tickets": 20 }
//     `available_tickets` becomes `total_tickets` and the reservations of that
//     event are forgotten. Used by the k6 test to prepare an event.
// GET /metrics
//     Return metrics in Prometheus text format.
//
// Metrics
// -------
// inventory_requests_total : Counter
//     HTTP requests received by the Inventory service. Labels: `endpoint`, `http_status`.
// inventory_request_duration_seconds : Histogram
//     Duration of Inventory HTTP requests in seconds. Label: `endpoint`.
// inventory_reservations_total : Counter
//     Results of POST /inventory/reserve. Label: `result`
//     (reserved | replayed | insufficient_stock | unknown_event | conflict).
// inventory_releases_total : Counter
//     Results of POST /inventory/release. Label: `result`
//     (released | replayed | unknown_reservation).
// inventory_available_tickets : Gauge
//     Tickets still available. Label: `event_id`.
//
// Environment Variables
// ---------------------
// PORT : int, optional
//     Port to listen on (default `8005`).
// INITIAL_STOCK : str, optional
//     JSON object `{ "<event_id>": <total_tickets>, ... }` with the stock at
//     startup (default: the events of the Catalog with their `total_tickets`).
//
// ===========================================================================

import * as raft from './raft-consensus.mjs';
import express from 'express';
import client from 'prom-client';
import { randomUUID } from 'node:crypto';

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

const PORT = Number(process.env.PORT) || 8005;

// Stock at startup: the events of the Catalog (catalog/data/events.json) with
// their `total_tickets`. Can be replaced with the INITIAL_STOCK variable.
const DEFAULT_INITIAL_STOCK = { "evt-101": 60000, "evt-102": 50000, "evt-103": 55000, "evt-104": 20000 };

let raftNode = null;
let raftPeerUrls = new Map();

// Read the stock at startup.
//
// Returns
// -------
// object
//     `{ event_id: total_tickets }` from INITIAL_STOCK, or the default stock.
//
// Raises
// ------
// Error
//     If INITIAL_STOCK is not a JSON object of non-negative integers.
function loadInitialStock() {
  if (!process.env.INITIAL_STOCK)
    return DEFAULT_INITIAL_STOCK;

  const stock = JSON.parse(process.env.INITIAL_STOCK);

  const valid = stock !== null && typeof stock === "object" && !Array.isArray(stock)
    && Object.values(stock).every((total) => Number.isInteger(total) && total >= 0);

  if (!valid)
    throw new Error("INITIAL_STOCK must be a JSON object { event_id: total_tickets }");

  return stock;
}

// ---------------------------------------------------------------------------
// Data
// ---------------------------------------------------------------------------

// In-memory stock of the service (inventory_db). Keys are `event_id` (str) and
// values are Stock objects:
//
// event_id : str
//     Event id.
// total_tickets : int
//     Number of tickets to sell.
// available_tickets : int
//     Tickets still available (0 to `total_tickets`).
const stocks = new Map();

// In-memory reservations. Keys are `order_id` (str) and values are
// Reservation objects:
//
// order_id : str
//     Order that reserved the tickets. One reservation per order.
// event_id : str
//     Event of the tickets.
// quantity : int
//     Number of tickets reserved.
// status : {"RESERVED", "RELEASED"}
//     RELEASED once the tickets were given back.
//
// Notes
// -----
// Keeping the reservation per `order_id` makes POST /inventory/reserve and
// POST /inventory/release idempotent, so the Order service can retry them
// without taking or giving back the tickets twice. The data is lost when the
// process restarts.
const reservations = new Map();
const pendingCommandResults = new Map();
let proposalQueue = Promise.resolve();
let raftStepQueue = Promise.resolve();

const initialStock = loadInitialStock();

// ---------------------------------------------------------------------------
// Prometheus metrics
// ---------------------------------------------------------------------------

const register = new client.Registry();
client.collectDefaultMetrics({ register });

const requestsTotal = new client.Counter({
  name: "inventory_requests_total",
  help: "Total HTTP requests received by the Inventory service",
  labelNames: ["endpoint", "http_status"],
  registers: [register],
});

const requestDuration = new client.Histogram({
  name: "inventory_request_duration_seconds",
  help: "Duration of Inventory HTTP requests in seconds",
  labelNames: ["endpoint"],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
  registers: [register],
});

const reservationsTotal = new client.Counter({
  name: "inventory_reservations_total",
  help: "Results of POST /inventory/reserve",
  labelNames: ["result"],
  registers: [register],
});

const releasesTotal = new client.Counter({
  name: "inventory_releases_total",
  help: "Results of POST /inventory/release",
  labelNames: ["result"],
  registers: [register],
  
});

/*•	raft_is_leader: Gauge indicando o papel do nó (1=Líder, 0=Seguidor).
•	raft_current_term: Gauge do número de época Raft.
•	raft_commit_index: Gauge do último índice do log que foi committed.
•	raft_replication_latency_seconds: Histogram para medir o tempo de replicação do registo do líder para o seguidor.
*/

const raftIsLeader = new client.Gauge({
  name: "raft_is_leader",
  help: "Indicates the role of the node (1=Leader, 0=Follower)",
  labelNames: ["node_id"],
  registers: [register],
});

const raftCurrentTerm = new client.Gauge({
  name: "raft_current_term",
  help: "Raft epoch number",
  labelNames: ["node_id"],
  registers: [register],
});

const raftCommitIndex = new client.Gauge({
  name: "raft_commit_index",
  help: "Last log index that was committed",
  labelNames: ["node_id"],
  registers: [register],
});

const raftReplicationLatency = new client.Histogram({
  name: "raft_replication_latency_seconds",
  help: "Time for a leader log-replication message to be processed by a follower",
  labelNames: ["node_id", "follower_id"],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
  registers: [register],
});


// The gauge is filled on every scrape from the current stock.
new client.Gauge({
  name: "inventory_available_tickets",
  help: "Tickets still available, by event",
  labelNames: ["event_id"],
  registers: [register],
  collect() {
    this.reset();

    for (const stock of stocks.values())
      this.set({ event_id: stock.event_id }, stock.available_tickets);
  },
});

// Show every result label with 0 from the start, so dashboards do not show
// "no data" before the first request.
for (const result of ["reserved", "replayed", "insufficient_stock", "unknown_event", "conflict"])
  reservationsTotal.inc({ result }, 0);

for (const result of ["released", "replayed", "unknown_reservation"])
  releasesTotal.inc({ result }, 0);

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const isText = (value) => typeof value === "string" && value.trim() !== "";

// Validate the body of POST /inventory/reserve.
//
// Parameters
// ----------
// body : object
//     Request body with `event_id`, `order_id` and `quantity`.
//
// Returns
// -------
// string[]
//     Validation error messages; empty when the body is valid.
function validateReserve(body) {
  const errors = [];

  if (!isText(body.event_id)) errors.push("event_id is required");
  if (!isText(body.order_id)) errors.push("order_id is required");
  if (!Number.isInteger(body.quantity) || body.quantity < 1) errors.push("quantity must be an integer greater than 0");

  return errors;
}

// Validate the body of POST /inventory/stock.
//
// Parameters
// ----------
// body : object
//     Request body with `event_id` and `total_tickets`.
//
// Returns
// -------
// string[]
//     Validation error messages; empty when the body is valid.
function validateStock(body) {
  const errors = [];

  if (!isText(body.event_id)) errors.push("event_id is required");
  if (!Number.isInteger(body.total_tickets) || body.total_tickets < 0) errors.push("total_tickets must be an integer greater than or equal to 0");

  return errors;
}

// Apply the initial stock through a committed Raft entry.
function applyInventoryCommand(command) {
  if (!command || typeof command !== "object" || !command.type) {
    return;
  }

  switch (command.type) {

    // Initialize stock on all replicas.
    case "INITIALIZE": {
      if (stocks.size === 0) {
        for (const [eventId, total] of Object.entries(command.stock)) {
          stocks.set(eventId, {
            event_id: eventId,
            total_tickets: total,
            available_tickets: total
          });
        }
      }
      return { initialized: true };
    }
    
    case "RESERVE": {
      const { event_id, order_id, quantity } = command;
      const stock = stocks.get(event_id);

      if (!stock) {
        return {
          status: 404,
          body: { error: "Event not found in Inventory", code: "UNKNOWN_EVENT" }
        };
      }

      const existing = reservations.get(order_id);

      if (existing) {
        const sameReservation = existing.event_id === event_id && existing.quantity === quantity;

        if (!sameReservation || existing.status === "RELEASED") {
          return {
            status: 409,
            body: {
              error: "Order id already used for another reservation",
              code: "RESERVATION_CONFLICT"
            }
          }; 
        }
        return {
          status: 200,
          body: { ...existing, available_tickets: stock.available_tickets }
        };
      }

      if (stock.available_tickets < quantity) {
        return {
          status: 409,
          body: {
            error: "Not enough tickets available",
            code: "OUT_OF_STOCK",
            available_tickets: stock.available_tickets
          }
        };
      }
    
      stock.available_tickets -= quantity;
      const reservation = {order_id, event_id, quantity, status: "RESERVED"};
      reservations.set(order_id, reservation);

      return {
        status: 201,
        body: { ...reservation, available_tickets: stock.available_tickets }
      };
    }
    

    case "RELEASE": {
      const reservation = reservations.get(command.order_id);

      if (!reservation) {
        return {
          status: 404,
          body: {
            error: "Reservation not found",
            code: "RESERVATION_NOT_FOUND"
          }
        };
      }

      const stock = stocks.get(reservation.event_id);

      if (reservation.status === "RELEASED") {
        return {
          status: 200,
          replayed: true,
          body: { ...reservation, available_tickets: stock.available_tickets }
        };
      }

      stock.available_tickets = Math.min(
        stock.total_tickets,
        stock.available_tickets + reservation.quantity
      );

      reservation.status = "RELEASED";

      return {
        status: 200,
        replayed: false,
        body: { ...reservation, available_tickets: stock.available_tickets }
      };
    }
    
    case "SET_STOCK":{
      const existed = stocks.has(command.event_id);

      for (const [orderId, reservation] of reservations) {
        if (reservation.event_id === command.event_id) {
          reservations.delete(orderId);
        }
      }

      const stock = {
        event_id: command.event_id,
        total_tickets: command.total_tickets,
        available_tickets: command.total_tickets
      };

      stocks.set(command.event_id, stock);

      return {
        status: existed ? 200 : 201,
        body: stock
      };
    }
  
    default:
      throw new Error(`Unknown inventory command: ${command.type}`);
  }
}

function decodeEntry(rawEntry) {
  const payload = rawEntry?.data ?? rawEntry?.command ?? rawEntry?.payload ?? rawEntry;
  if (payload == null) return null;

  let text =
    payload instanceof Uint8Array
      ? new TextDecoder().decode(payload)
      : typeof payload === "string"
        ? payload
        : JSON.stringify(payload);

  text = text.trim();
  if (!text) return null;

  // Decode base64 payloads (such as "eyJ0eXBlIj...") before JSON.parse
  if (!text.startsWith("{") && !text.startsWith("[")) {
    const decoded = Buffer.from(text, "base64").toString("utf8").trim();
    if (decoded.startsWith("{") || decoded.startsWith("[")) {
      text = decoded;
    }
  }

  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === "object" && parsed.type ? parsed : null;
  } catch {
    return null;
  }
}
// Propose a command to the Raft cluster, forwarding it to the leader if necessary.

function propose(command, forwardPath) {
  const result = proposalQueue.then(() => proposeNow(command, forwardPath));
  proposalQueue = result.then(() => undefined, () => undefined);
  return result;
}

async function proposeNow(command, forwardPath) {
  const requestId = randomUUID();
  const payload = JSON.stringify({ ...command, request_id: requestId });
  let resolveAppliedResult;
  const appliedResult = new Promise((resolve) => {
    resolveAppliedResult = resolve;
  });
  pendingCommandResults.set(requestId, resolveAppliedResult);

  try {
    await raftNode.schedulePropose(payload, {
      autoForward: true,
      waitFor: "apply",
      timeout: 15000,
    });
    const result = await appliedResult;
    return { proxied: false, result };
  } catch (err) {
    pendingCommandResults.delete(requestId);
    const leaderId = await raft.resolveLeaderId(err, raftNode);
    const leaderUrl = leaderId && leaderId !== String(raftNode.id) ? raftPeerUrls.get(leaderId) : null;

    if (!forwardPath || !leaderUrl) {
      throw err;
    }

    const res = await fetch(`${leaderUrl}${forwardPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: payload,
    });

    const data = await res.json();
    if (!res.ok) {
      throw Object.assign(new Error(data.error || "Proxy request failed"), {
        status: res.status,
        data,
      });
    }

    return { proxied: true, httpStatus: res.status, data };
  }
}

// ---------------------------------------------------------------------------
// Application
// ---------------------------------------------------------------------------

const app = express();

// Record the Prometheus metrics of every HTTP request.
//
// Parameters
// ----------
// req : express.Request
//     Incoming request.
// res : express.Response
//     Outgoing response; the metrics are recorded when it finishes.
// next : function
//     Passes control to the next handler.
//
// Notes
// -----
// The `endpoint` label uses the route pattern (e.g. `/inventory/:event_id`)
// instead of the real URL, so each id does not create a new time series.
// Requests that match no route are labelled `unmatched`.
app.use((req, res, next) => {
  const stopTimer = requestDuration.startTimer();

  res.on("finish", () => {
    const endpoint = req.route ? req.baseUrl + req.route.path : "unmatched";
    requestsTotal.inc({ endpoint, http_status: res.statusCode });
    stopTimer({ endpoint });
  });

  next();
});

app.use("/raft/step", express.json({ limit: "10mb" }));
app.use(express.json());

function stepRaftMessage(msg) {
  const operation = raftStepQueue.then(() => raftNode.step(msg));
  raftStepQueue = operation.then(() => undefined, () => undefined);
  return operation;
}

// ---------------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------------

// POST /inventory/reserve
//
// Take tickets out of the stock for an order (Saga step 1).
//
// Parameters
// ----------
// event_id : str
//     Event of the tickets (request body).
// order_id : str
//     Order that reserves them (request body).
// quantity : int
//     Number of tickets, at least 1 (request body).
//
// Returns
// -------
// 201 : Reservation + available_tickets
//     Tickets reserved.
// 200 : Reservation + available_tickets
//     The order had already reserved these tickets (idempotency).
// 400 : {"error", "details"}
//     Invalid body.
// 404 : {"error", "code": "UNKNOWN_EVENT"}
//     The event has no stock.
// 409 : {"error", "code", "available_tickets"?}
//     `OUT_OF_STOCK` when there are fewer tickets than requested;
//     `RESERVATION_CONFLICT` when the order id was used for another reservation
//     or its tickets were already released.
//
// Notes
// -----
// The committed Raft command checks and decrements stock together, so
// concurrent reservations cannot both take the last tickets.
app.post("/inventory/reserve", async (req, res) => {
  const body = req.body || {};
  const errors = validateReserve(body);

  if (errors.length > 0)
    return res.status(400).json({ error: "Invalid reservation", details: errors });

  try {
    const proposed = await propose(
      {
        type: "RESERVE",
        order_id: body.order_id,
        event_id: body.event_id,
        quantity: body.quantity,
      },
      "/inventory/reserve"
    );

    if (proposed?.proxied) {
      return res.status(proposed.httpStatus).json(proposed.data);
    }

    const outcome = proposed?.result ?? proposed;

    if (!Number.isInteger(outcome?.status) || !outcome.body) {
      throw new Error("Raft returned no applied reservation result");
    }

    const status = outcome.status;
    const responseBody = outcome.body;

    if (status === 201) {
      reservationsTotal.inc({ result: "reserved" });
    } else if (status === 200) {
      reservationsTotal.inc({ result: "replayed" });
    } else if (status === 409) {
      reservationsTotal.inc({
        result: responseBody.code === "OUT_OF_STOCK" ? "insufficient_stock" : "conflict",
      });
    } else if (status === 404) {
      reservationsTotal.inc({ result: "unknown_event" });
    }

    return res.status(status).json(responseBody);
  } catch (error) {
    if (Number.isInteger(error?.status) && error.data) {
      return res.status(error.status).json(error.data);
    }

    console.error("Reserve proposal failed:", error);
    return res.status(503).json({
      error: "Could not reserve stock through Raft",
      code: "RAFT_UNAVAILABLE",
    });
  }
});

// POST /inventory/release
//
// Give the tickets of a reservation back to the stock (Saga compensation).
//
// Parameters
// ----------
// order_id : str
//     Order whose reservation is released (request body).
//
// Returns
// -------
// 200 : Reservation + available_tickets
//     Tickets released, or already released before (idempotency).
// 400 : {"error", "details"}
//     Invalid body.
// 404 : {"error", "code": "RESERVATION_NOT_FOUND"}
//     That order has no reservation (nothing to undo).
//
// Notes
// -----
// The stock never goes above `total_tickets`.
app.post("/inventory/release", async (req, res) => {
  const body = req.body || {};

  if (!body?.order_id) {
    return res.status(400).json({ error: "Missing order_id", code: "INVALID_RELEASE" });
  }

  try {
    const proposed = await propose(
      {
        type: "RELEASE",
        order_id: body.order_id,
        event_id: body.event_id,
        quantity: body.quantity,
      },
      "/inventory/release"
    );

    if (proposed?.proxied) {
      return res.status(proposed.httpStatus).json(proposed.data);
    }

    const outcome = proposed?.result ?? proposed;

    const status = Number.isInteger(outcome?.status) ? outcome.status : 200;
    const responseBody = outcome?.body ?? {
      order_id: body.order_id,
      status: "RELEASED",
    };

    if (status === 200) {
      releasesTotal.inc({ result: outcome?.replayed ? "replayed" : "released" });
    } else if (status === 404) {
      releasesTotal.inc({ result: "unknown_reservation" });
    }
    

    return res.status(status).json(responseBody);
  } catch (error) {
    if (Number.isInteger(error?.status) && error.data) {
      return res.status(error.status).json(error.data);
    }

    console.error("Release proposal failed:", error);
    return res.status(503).json({
      error: "Could not release stock through Raft",
      code: "RAFT_UNAVAILABLE",
    });
  }
});


// GET /inventory/:event_id
//
// Parameters
// ----------
// event_id : str
//     Event id from the URL.
//
// Returns
// -------
// 200 : Stock
//     `event_id`, `total_tickets` and `available_tickets`.
// 404 : {"error": "Event not found in Inventory"}
//     If the event has no stock.
app.get("/inventory/:event_id", async (req, res) => {
  try {
    console.log("raftNode:", raftNode ? "initialized" : "not initialized");

    const readIdx = await raftNode.readIndex();
    if (readIdx > 0) {
      await raftNode.waitForCommit(readIdx, { localApply: true });
    }
  } catch (error) {
    const leaderId = error?.code === "NotLeader"
      ? await raft.resolveLeaderId(error, raftNode)
      : null;
    const leaderUrl = leaderId && leaderId !== String(raftNode.id)
      ? raftPeerUrls.get(leaderId)
      : null;

    if (leaderUrl) {
      try {
        const leaderResponse = await fetch(
          `${leaderUrl}/inventory/${encodeURIComponent(req.params.event_id)}`,
          { signal: AbortSignal.timeout(5000) }
        );
        const body = await leaderResponse.text();
        const contentType = leaderResponse.headers.get("content-type");

        res.status(leaderResponse.status);
        if (contentType) res.set("Content-Type", contentType);
        return res.send(body);
      } catch (forwardError) {
        console.error("Forwarding stock read to Raft leader failed:", forwardError);
      }
    }

    console.error("readIndex failed:", error);
    console.error(`[inventory ${process.env.RAFT_ID || "unknown"}] readIndex failed:`, error?.code || error?.name, error?.message, "leaderId:", error?.leaderId);
    return res.status(503).json({
      error: "Raft unavailable",
      code: "RAFT_UNAVAILABLE"
    });
  }
  const stock = stocks.get(req.params.event_id);

  if (!stock)
    return res.status(404).json({ error: "Event not found in Inventory" });

  res.json(stock);
});

// POST /inventory/stock
//
// Create the stock of an event or reset an existing one.
//
// Parameters
// ----------
// event_id : str
//     Event id (request body).
// total_tickets : int
//     Number of tickets to sell, 0 or more (request body).
//
// Returns
// -------
// 201 : Stock
//     The stock was created.
// 200 : Stock
//     The stock already existed and was reset.
// 400 : {"error", "details"}
//     Invalid body.
//
// Notes
// -----
// `available_tickets` is set to `total_tickets` and the reservations of the
// event are deleted, so a later release of an old order cannot add tickets.
app.post("/inventory/stock", async (req, res) => {
  const body = req.body || {};
  const errors = validateStock(body);

  if (errors.length > 0)
    return res.status(400).json({ error: "Invalid stock", details: errors });

    try {
      const proposed = await propose({
        type: "SET_STOCK",
        event_id: body.event_id,
        total_tickets: body.total_tickets
      },
      "/inventory/stock"
    );

      if (proposed?.proxied) {
        return res.status(proposed.httpStatus).json(proposed.data);
      }

      const outcome = proposed?.result ?? proposed;

      const eventId = String(body.event_id).trim();
      const stock = stocks?.get?.(eventId);

      if (stocks && !stock) {
        return res.status(500).json({
          error: "Stock update did not apply to state",
          code: "APPLY_INCOMPLETE",
        });
      }

      console.log(
        `Stock of ${body.event_id} set to ${body.total_tickets} tickets`
      );

      const statusCode = Number.isInteger(outcome?.status) ? outcome.status : 200;
      const payload = outcome?.body ?? stock ?? {
        event_id: eventId,
        total_tickets: Number(body.total_tickets),
        available_tickets: Number(body.total_tickets),
        outcome,
      };

      return res.status(statusCode).json(payload);

    } catch (error) {
      if (Number.isInteger(error?.status) && error.data) {
        return res.status(error.status).json(error.data);
      }

      console.error("Stock update failed:", error);

      return res.status(503).json({
        error: "Could not update stock through Raft",
        code: "RAFT_UNAVAILABLE"
      });
    }
});


// GET /metrics
//
// Returns
// -------
// 200 : text/plain
//     All the metrics of this service in Prometheus text format (scraped by
//     Prometheus).
app.get("/metrics", async (req, res) => {
  try {
    const status = typeof raftNode?.status === "function"
      ? await raftNode.status()
      : null;

    if (status) {
      const labels = { node_id: process.env.RAFT_ID || "unknown" };

      raftIsLeader.set(labels, status.role === "leader" ? 1 : 0);
      raftCurrentTerm.set(labels, Number(status.term) || 0);
      raftCommitIndex.set(labels, Number(status.commitIndex) || 0);
    }
  } catch (error) {
    console.error("Failed to read Raft status for metrics:", error);
  }

  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});

//raft endpoint to receive raft messages from other nodes
app.post("/raft/step", async (req, res) => {
  if (!raftNode) {
    return res.status(503).json({ ok: false, error: "Raft node not initialized" });
  }

  const msg = req.body?.msg ?? req.body;
  if (!msg || typeof msg !== "object") {
    return res.status(400).json({ ok: false, error: "Missing Raft message payload" });
  }

  try {
    const result = await stepRaftMessage(msg);
    return res.status(200).json({ ok: true, result: result ?? null });
  } catch (error) {
    console.error("Failed to step Raft message:", error);
    return res.status(500).json({ ok: false, error: error.message });
  }
});

// ---------------------------------------------------------------------------
// Error handling
// ---------------------------------------------------------------------------

// Fallback for any route that does not exist.
//
// Returns
// -------
// 404 : {"error": "Route not found"}
app.use((req, res) => { res.status(404).json({ error: "Route not found" }); });

// Express error handler (last middleware).
//
// Parameters
// ----------
// err : Error
//     Error thrown by a previous handler. `err.status` is set by Express for
//     client errors, e.g. a body that is not valid JSON.
// req, res, next : express objects
//     `next` is unused but must be declared: Express recognises an error
//     handler by its four parameters.
//
// Returns
// -------
// 4xx : {"error": "Invalid request body"}
//     When `err.status` is a client error.
// 500 : {"error": "Internal server error"}
//     Any other error (also printed to the console).
// eslint-disable-next-line no-unused-vars
app.use((err, req, res, next) => {
  if (err.status >= 400 && err.status < 500)
    return res.status(err.status).json({ error: "Invalid request body" });

  console.error(err);
  res.status(500).json({ error: "Internal server error" });
});

// ---------------------------------------------------------------------------
// Startup
// ---------------------------------------------------------------------------

// Start the HTTP server on `PORT`.
async function startServer() {
  
  try {
    const { node, peerUrls } = await raft.createRaftReplica({
      onReplicationLatency: (leaderId, followerId, seconds) => {
        raftReplicationLatency.observe(
          { node_id: leaderId, follower_id: followerId },
          seconds
        );
      },
      apply: async (rawEntry) => {
      const command = decodeEntry(rawEntry);
      if (!command) return;
      const result = applyInventoryCommand(command);
      const resolveResult = pendingCommandResults.get(command.request_id);
      if (resolveResult) {
        pendingCommandResults.delete(command.request_id);
        resolveResult(result);
      }
      return result;
      }
    });

    raftNode = node;
    raftPeerUrls = peerUrls;

    console.log(`Raft node ${process.env.RAFT_ID} started with peers:`, Array.from(raftPeerUrls.entries()));

    //wait for raft server to be ready before starting the express server
    await new Promise((resolve) => {
      app.listen(PORT, "0.0.0.0", () => {
        console.log(`Inventory running on port ${PORT} (${stocks.size} events in stock)`);
        resolve();
      });
    });

    // Wait for a leader to be elected before proposing the INITIALIZE command.
    const leaderId = await raftNode.waitForLeader(30000);
    console.log(`Leader elected: ${leaderId}`);

    if (String(process.env.RAFT_ID) === String(leaderId)) {
      await propose({
        type: "INITIALIZE",
        stock: initialStock,
      },
      null // No forwardPath needed for the leader
      );
      console.log(`Inventory running on port ${PORT} (${stocks.size} events in stock)`);
    }

  } catch (error) {
    console.error("Failed to start Inventory:", error);
    process.exit(1);
  }
}

startServer();
