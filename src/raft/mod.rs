/// Raft Consensus Protocol Simulation
/// For a distributed KV store to be highly available and partition tolerant (CP in CAP theorem),
/// data must be replicated across multiple nodes. Raft ensures all nodes agree on the WAL.

#[derive(Debug, PartialEq)]
pub enum NodeState {
    Leader,
    Follower,
    Candidate,
}

pub struct RaftNode {
    pub id: u32,
    pub state: NodeState,
    pub current_term: u64,
    pub log_index: u64,
}

impl RaftNode {
    pub fn new(id: u32) -> Self {
        println!("[Raft] Initializing Raft Node {} (Follower)", id);
        RaftNode {
            id,
            state: NodeState::Follower,
            current_term: 0,
            log_index: 0,
        }
    }

    pub fn append_entries(&mut self, term: u64, leader_id: u32, entries: usize) -> bool {
        if term < self.current_term {
            return false; // Reject from obsolete leader
        }
        self.current_term = term;
        self.state = NodeState::Follower;
        self.log_index += entries as u64;
        
        println!("[Raft] Node {} replicated {} entries from Leader {}", self.id, entries, leader_id);
        true
    }
}
