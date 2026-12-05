
import http from "node:http";
import {
  ThreadedRaftNode
} from "@distributed-cordis/raft-logic";

const id = process.env.RAFT_ID;
const port = Number(process.env.RAFT_PORT || 9005);

if (!id) {
  throw new Error("RAFT_ID is required");
}

// Convert: 1=raft1:9005,2=raft2:9005,3=raft3:9005
const peers = new Map(
  process.env.RAFT_PEERS.split(",").map(item => {
    const [nodeId, address] = item.split("=");
    return [nodeId, address];
  })
);

let node;

function peerUrl(nodeId, path) {
  const address = peers.get(String(nodeId));

  if (!address) {
    throw new Error(`Unknown Raft peer: ${nodeId}`);
  }

  return `http://${address}${path}`;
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

  return body.data;
}

// HTTP transport between containers
const transport = {
  register(raftNode) {
    node = raftNode;
  },

  async send(fromId, messages) {
    for (const message of messages || []) {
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
        // Raft will retry messages through subsequent protocol rounds.
        console.warn(
          `[${id}] Could not deliver message to ${message.to}:`,
          error.message
        );
      }
    }
  },

  async sendClientRequest(leaderId, data, options = {}) {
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
            waitFor: options.waitFor || "commit",
            timeout: options.timeout || 10000
          }
        }),
        signal: AbortSignal.timeout(options.timeout || 10000)
      }
    );

    const result = await response.json();

    if (!response.ok) {
      const error = new Error(result.error || "Client request failed");
      error.code = result.code;
      throw error;
    }

    return result;
  }
};

// Read HTTP request body
async function readBody(request) {
  const chunks = [];
  let size = 0;

  for await (const chunk of request) {
    size += chunk.length;

    if (size > 1024 * 1024) {
      throw new Error("Request body too large");
    }

    chunks.push(chunk);
  }

  return JSON.parse(Buffer.concat(chunks).toString());
}

// HTTP server for incoming Raft traffic
const server = http.createServer(async (req, res) => {
  try {
    if (req.method !== "POST") {
      res.writeHead(404).end();
      return;
    }

    const body = await readBody(req);

    if (req.url === "/raft/message") {
      if (!node) {
        res.writeHead(503).end("Raft node not ready");
        return;
      }

      await node.step(body);

      res.writeHead(204).end();
      return;
    }

    if (req.url === "/raft/client-request") {
      if (!node) {
        res.writeHead(503).end("Raft node not ready");
        return;
      }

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
    console.error(`[${id}] HTTP error:`, error);

    res.writeHead(500, {
      "Content-Type": "application/json"
    });

    res.end(JSON.stringify({
      error: error.message,
      code: error.code
    }));
  }
});

async function main() {
  console.log(`[${id}] Starting HTTP server on port ${port}`);

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "0.0.0.0", resolve);
  });

  node = new ThreadedRaftNode({
    id,
    peers: ["1", "2", "3"],

    electionTick: 10,
    heartbeatTick: 1,

    preVote: true,
    checkQuorum: true,

    transport,

    tickIntervalMs: 100,

    workerStorage: {
      kind: "sqlite",
      options: {
        file: `/data/raft-${id}.sqlite`
      }
    },

    apply: async (entry) => {
      if (entry.data) {
        const decoded = Buffer.from(
          entry.data,
          "base64"
        ).toString("utf8");

        console.log(`[${id}] Applied entry:`, decoded);
      }
    },

    onStateUpdate: (state) => {
      console.log(
        `[${id}] role=${state.role} term=${state.term} leader=${state.lead}`
      );
    }
  });

  console.log(`[${id}] Starting Raft node`);

  await node.start();

  console.log(`[${id}] Raft node started`);

  // Node 1 submits one test proposal.
  if (id === "1") {
    try {
      const leaderId = await node.waitForLeader(20000);

      console.log(`[1] Elected leader: ${leaderId}`);

      const result = await node.clientRequest(
        JSON.stringify({
          type: "TEST",
          message: "Hello from Docker Raft!"
        }),
        {
          waitFor: "apply",
          timeout: 15000
        }
      );

      console.log("[1] Proposal successfully applied!");
      console.log("[1] Result:", result);

    } catch (error) {
      console.error("[1] Test proposal failed:", error);
    }
  }

  console.log(`[${id}] Running`);
}

async function shutdown() {
  console.log(`[${id}] Shutting down`);

  if (node) {
    await node.stop();
  }

  server.close();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
