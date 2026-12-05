
import http from "node:http";
import fs from "node:fs/promises";
import path from "node:path";

import { ThreadedRaftNode } from "@distributed-cordis/raft-logic";

const PORT = Number(process.env.RAFT_PORT || 9005);
const DATA_DIR = process.env.DATA_DIR || "/data/raft";

function getNodeId() {
  if (process.env.RAFT_ID) {
    return String(process.env.RAFT_ID);
  }

  // StatefulSet pod names end in an ordinal: inventory-0, inventory-1...
  const match = (process.env.HOSTNAME || "").match(/-(\d+)$/);

  if (match) {
    return String(Number(match[1]) + 1);
  }

  throw new Error("RAFT_ID or a StatefulSet hostname is required");
}

function getPeers() {
  const configured =
    process.env.RAFT_PEERS || process.env.PEERS;

  if (!configured) {
    throw new Error("RAFT_PEERS or PEERS is required");
  }

  const entries = configured.split(",").map(value => value.trim());

  return new Map(
    entries.map((entry, index) => {
      // Supports either "1=host:9005" or "host:9005".
      const separator = entry.indexOf("=");

      if (separator !== -1) {
        const id = entry.slice(0, separator).trim();
        const address = entry.slice(separator + 1).trim();

        return [id, address];
      }

      return [String(index + 1), entry];
    })
  );
}

function encodeData(data) {
  if (typeof data === "string") {
    return { data, encoding: "text" };
  }

  const buffer = data instanceof ArrayBuffer
    ? Buffer.from(data)
    : Buffer.from(data);

  return {
    data: buffer.toString("base64"),
    encoding: "base64"
  };
}

function decodeData(body) {
  if (body.encoding === "base64") {
    return new Uint8Array(
      Buffer.from(body.data, "base64")
    );
  }

  if (body.encoding === "text") {
    return body.data;
  }

  throw new Error("Unsupported data encoding");
}

async function readBody(req) {
  const chunks = [];
  let size = 0;

  for await (const chunk of req) {
    size += chunk.length;

    if (size > 1024 * 1024) {
      throw new Error("Request body too large");
    }

    chunks.push(chunk);
  }

  return JSON.parse(
    Buffer.concat(chunks).toString("utf8")
  );
}

export async function createRaftNode({ apply }) {
  const id = getNodeId();
  const peers = getPeers();

  if (!peers.has(id)) {
    throw new Error(`Node ${id} is missing from the peer list`);
  }

  if (peers.size !== 3) {
    throw new Error("This Inventory cluster expects exactly 3 peers");
  }

  await fs.mkdir(DATA_DIR, { recursive: true });

  let node;
  let stopped = false;

  function peerUrl(peerId, endpoint) {
    const address = peers.get(String(peerId));

    if (!address) {
      throw new Error(`Unknown Raft peer: ${peerId}`);
    }

    return `http://${address}${endpoint}`;
  }

  const transport = {
    register(raftNode) {
      node = raftNode;
    },

    async send(fromId, messages) {
      // A failed delivery is logged. Raft will retry protocol messages.
      await Promise.allSettled(
        (messages || []).map(async message => {
          try {
            const response = await fetch(
              peerUrl(message.to, "/raft/message"),
              {
                method: "POST",
                headers: {
                  "Content-Type": "application/json"
                },
                body: JSON.stringify(message),
                signal: AbortSignal.timeout(2000)
              }
            );

            if (!response.ok) {
              throw new Error(`HTTP ${response.status}`);
            }
          } catch (error) {
            console.warn(
              `[Raft ${id}] Delivery to ${message.to} failed:`,
              error.message
            );
          }
        })
      );
    },

    async sendClientRequest(leaderId, data, options = {}) {
      const timeout = options.timeout || 10000;

      const response = await fetch(
        peerUrl(leaderId, "/raft/client-request"),
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json"
          },
          body: JSON.stringify({
            ...encodeData(data),
            options: {
              waitFor: options.waitFor || "apply",
              timeout
            }
          }),
          signal: AbortSignal.timeout(timeout)
        }
      );

      const result = await response.json();

      if (!response.ok) {
        const error = new Error(
          result.error || "Raft client request failed"
        );

        error.code = result.code;
        throw error;
      }

      return result;
    }
  };

  const server = http.createServer(async (req, res) => {
    try {
      if (req.method !== "POST") {
        res.writeHead(404).end();
        return;
      }

      const body = await readBody(req);

      if (!node) {
        res.writeHead(503).end("Raft node not ready");
        return;
      }

      if (req.url === "/raft/message") {
        await node.step(body);

        res.writeHead(204).end();
        return;
      }

      if (req.url === "/raft/client-request") {
        const result = await node.clientRequest(
          decodeData(body),
          {
            ...body.options,
            autoForward: false
          }
        );

        res.writeHead(200, {
          "Content-Type": "application/json"
        });

        res.end(JSON.stringify(result));
        return;
      }

      res.writeHead(404).end();

    } catch (error) {
      console.error(`[Raft ${id}] HTTP error:`, error);

      const status =
        error.code === "NotLeader" ? 409 :
        error.code === "Timeout" ? 504 : 500;

      if (!res.headersSent) {
        res.writeHead(status, {
          "Content-Type": "application/json"
        });

        res.end(JSON.stringify({
          error: error.message,
          code: error.code
        }));
      }
    }
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(PORT, "0.0.0.0", resolve);
  });

  console.log(`[Raft ${id}] HTTP transport listening on ${PORT}`);

  node = new ThreadedRaftNode({
    id,
    peers: [...peers.keys()],

    electionTick: 10,
    heartbeatTick: 1,

    preVote: true,
    checkQuorum: true,

    transport,

    tickIntervalMs: 100,

    workerStorage: {
      kind: "sqlite",
      options: {
        file: path.join(DATA_DIR, `raft-${id}.sqlite`)
      }
    },

    apply,

    onStateUpdate(state) {
      console.log(
        `[Raft ${id}] role=${state.role} term=${state.term} leader=${state.lead} commit=${state.commitIndex}`
      );
    }
  });

  try {
    await node.start();
  } catch (error) {
    server.close();
    throw error;
  }

  console.log(`[Raft ${id}] Node started`);

  return {
    id,
    node,

    async propose(operation) {
      return node.clientRequest(
        JSON.stringify(operation),
        {
          waitFor: "apply",
          timeout: 10000
        }
      );
    },

    async status() {
      return node.status();
    },

    async stop() {
      if (stopped) return;
      stopped = true;

      console.log(`[Raft ${id}] Shutting down`);

      await node.stop({
        drainApply: true,
        drainTicks: true
      });

      await new Promise(resolve => {
        server.close(resolve);
      });
    }
  };
}
