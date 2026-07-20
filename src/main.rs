use prometheus_kv::storage::StorageEngine;
use prometheus_kv::wal::Wal;
use prometheus_kv::raft::RaftNode;
use prometheus_kv::network::RpcServer;
use std::time::Instant;

fn main() {
    println!("====================================================");
    println!("  PROMETHEUS DISTRIBUTED KV STORE");
    println!("  LSM-Tree, WAL, and Raft Engine (Rust)");
    println!("====================================================\n");

    // 1. Initialize Network & Raft
    let _network = RpcServer::new(6379);
    let mut raft = RaftNode::new(1);
    raft.state = prometheus_kv::raft::NodeState::Leader;
    println!("[System] Node 1 elected as Raft Leader for Term 1\n");

    // 2. Initialize WAL
    let mut wal = Wal::new("prometheus.wal").expect("Failed to open WAL");
    let _ = wal.recover();

    // 3. Initialize Storage Engine
    let mut storage = StorageEngine::new();

    println!("\n[System] Simulating high-throughput workload (Writes)...");
    let start_write = Instant::now();
    let num_writes = 10_000;

    for i in 0..num_writes {
        let key = format!("user:{}:profile", i);
        let value = format!("{{'name': 'User {}', 'score': {}}}", i, i * 10).into_bytes();
        
        // 1. Append to WAL (Durability)
        let _ = wal.append(&key, &value, false);
        
        // 2. Write to MemTable (Speed)
        storage.put(key, value);
    }
    let write_duration = start_write.elapsed();

    // 4. Trigger compaction manually for demonstration
    // It normally happens in the background when threshold is reached
    println!("\n[System] Simulating high-throughput workload (Reads)...");
    let start_read = Instant::now();
    let num_reads = 5_000;
    
    let mut found = 0;
    for i in 0..num_reads {
        let key = format!("user:{}:profile", i);
        if let Some(_) = storage.get(&key) {
            found += 1;
        }
    }
    let read_duration = start_read.elapsed();

    storage.print_stats();

    println!("[Benchmark] {} Writes completed in {:?}", num_writes, write_duration);
    println!("[Benchmark] {} Reads completed in {:?} (Found: {})", num_reads, read_duration, found);
    
    // Cleanup WAL file for consecutive runs
    let _ = std::fs::remove_file("prometheus.wal");
}
