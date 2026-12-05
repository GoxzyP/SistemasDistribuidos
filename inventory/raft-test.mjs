
import {
  ThreadedRaftNode,
  InMemoryTransport
} from "@distributed-cordis/raft-logic";

const transport = new InMemoryTransport();

const peers = ["1", "2", "3"];

const common = {
  peers,
  electionTick: 10,
  heartbeatTick: 1,
  preVote: true,
  checkQuorum: false,
  transport,
  apply: async (entry) => {
    if (entry.data) {
      console.log("Committed:", entry.data);
    }
  },
  tickIntervalMs: 0
};

const n1 = new ThreadedRaftNode({ id: "1", ...common });
const n2 = new ThreadedRaftNode({ id: "2", ...common });
const n3 = new ThreadedRaftNode({ id: "3", ...common });

const nodes = [n1, n2, n3];

async function main() {
  try {
    console.log("Starting three Raft nodes...");

    await Promise.all(nodes.map(node => node.start()));

    async function driveTicks(rounds = 200) {
      for (let i = 0; i < rounds; i++) {
        await Promise.all(
          nodes.map(node => node.manualTick())
        );
      }
    }

    await driveTicks();

    const leaderId = await n1.runUntilStableLeader(5000);

    console.log("Leader elected:", leaderId);

    const leader = nodes.find(
      node => node === nodes[Number(leaderId) - 1]
    );

    const result = await leader.clientRequest(
      "stage-1-test-entry",
      {
        waitFor: "commit",
        timeout: 5000
      }
    );

    console.log("Entry committed!");
    console.log("Index:", result.index);
    console.log("Term:", result.term);

    await Promise.all(
      nodes.map(node =>
        node.waitForCommit(result.index, {
          localApply: true,
          timeout: 5000
        })
      )
    );

    console.log("\nAll nodes have applied the entry:");

    for (let i = 0; i < nodes.length; i++) {
      console.log(`Node ${i + 1}:`, await nodes[i].status());
    }

  } catch (error) {
    console.error("Raft test failed:", error);
  } finally {
    await Promise.all(
      nodes.map(node => node.stop())
    );
  }
}

main();
