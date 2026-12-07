import { ThreadedRaftNode, InMemoryTransport } from '@distributed-cordis/raft-logic';

const transport = new InMemoryTransport();


//Determines how many peers are in the cluster based on the RAFT_PEERS environment variable or defaults to 3 if not set.
export function parsePeers(rawPeers = '') {
  const peerUrls = new Map(
    rawPeers
      .split(',')
      .map((entry) => entry.trim().split('='))
      .filter(([id, url]) => id && url)
      .map(([id, url]) => [id.trim(), url.trim()])
  );

  return {
    peers: Array.from(peerUrls.keys()),
    peerUrls,
  };
}

// Creates an HTTP transport for Raft communication between nodes. It takes a map of peer URLs and returns an object with a send method that sends messages to the appropriate peer using HTTP POST requests.
export function createHttpTransport(peerUrls) {
  return {
    async send(fromId, msgs) {
      for (const msg of msgs) {
        const baseUrl = peerUrls.get(String(msg.to));
        if (!baseUrl) continue;

        await fetch(`${baseUrl}/raft/step`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ fromId, msg }),
        });
      }
    },
  };
}

const common = {
  peers: parsePeers(),
  electionTick: 10,
  heartbeatTick: 1,
  preVote: true,
  checkQuorum: false,
  transport,
  apply: async () => {},
  tickIntervalMs: 0 // manual ticking for determinism
};


export async function createRaftReplica({
  nodeId = process.env.RAFT_ID,
  rawPeers = process.env.RAFT_PEERS,
  dbPath = process.env.RAFT_DB_PATH || `/data/raft-${process.env.RAFT_ID}.sqlite`,
  apply,
}) {
  const { peers, peerUrls } = parsePeers(rawPeers);

  if (!nodeId || !peerUrls.has(nodeId)) {
    throw new Error(`Invalid or missing RAFT_ID "${nodeId}" for RAFT_PEERS`);
  }

  const node = new ThreadedRaftNode({
    id: nodeId,
    peers,
    electionTick: 10,
    heartbeatTick: 1,
    preVote: true,
    checkQuorum: false,
    transport: createHttpTransport(peerUrls),
    workerStorage: {
      kind: 'sqlite',
      options: { path: dbPath },
    },
    applyMode: 'main',
    apply,
    tickIntervalMs: 100,
  });

  await node.start();
  return { node, peers, peerUrls };
}

export async function getReplicaStatus(node) {
  return node.status();
}

export async function stepDownLeader(node, timeoutMs = 5000) {
  return node.stepDown(timeoutMs);
}

export async function resolveLeaderId(err, node) {
  if (err?.leaderId) return String(err.leaderId);
  if (err?.forwardHint?.id) return String(err.forwardHint.id);
  if (typeof node?.getLeaderId === "function") {
    const id = await node.getLeaderId();
    if (id) return String(id);
  }
  if (typeof node?.status === "function") {
    const st = await node.status();
    if (st?.lead) return String(st.lead);
  }
  return null;
}