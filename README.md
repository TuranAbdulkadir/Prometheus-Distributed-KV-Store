# Prometheus-Distributed-KV-Store 🔥💾

![Architecture](https://img.shields.io/badge/Architecture-Distributed%20Database-blue)
![Language](https://img.shields.io/badge/Core-Rust%202021-orange)
![Consensus](https://img.shields.io/badge/Consensus-Raft-cyan)

A **Distributed, Fault-Tolerant Key-Value Database** built from scratch in Rust.

Prometheus is designed to simulate the architecture of enterprise-grade NoSQL databases like Cassandra, DynamoDB, and RocksDB. It implements a complete Log-Structured Merge (LSM) Tree storage engine, a Write-Ahead Log (WAL) for crash resilience, and the Raft Consensus Protocol for multi-node data replication.

## 🚀 System Architecture

```mermaid
graph TD
    Client[Database Client]
    
    subgraph Node 1 - Leader
        RPC[gRPC Server]
        Raft[Raft Consensus Module]
        WAL[(Write-Ahead Log)]
        
        subgraph LSM-Tree Storage Engine
            MemTable[In-Memory MemTable]
            SSTable0[SSTable Level-0]
            SSTable1[SSTable Level-1]
            Compaction[Background Compaction]
        end
    end
    
    subgraph Node 2 - Follower
        FollowerRaft[Raft Module]
    end
    
    Client -->|PUT / GET| RPC
    RPC --> Raft
    Raft -->|Replicate Log| FollowerRaft
    Raft -->|1. Append to disk| WAL
    Raft -->|2. Write to memory| MemTable
    
    MemTable -->|Flush when full| SSTable0
    SSTable0 --> Compaction
    Compaction --> SSTable1
```

### Core Components
1. **LSM-Tree Storage Engine (`src/storage`):** Writes are buffered in memory (`MemTable`) for extreme throughput. When full, they are flushed to immutable disk files (`SSTables`). Background compaction merges these files, cleaning up deleted records (`Tombstones`).
2. **Write-Ahead Log (`src/wal`):** To prevent data loss if the server loses power before the MemTable is flushed to disk, all mutations are appended to an on-disk append-only log. On reboot, the log is replayed.
3. **Raft Consensus (`src/raft`):** Ensures that all database nodes agree on the state of the data. Handles leader election and log replication.

## 🛠️ Build & Benchmark

```bash
cargo build --release
cargo run --release
```

## 👨‍💻 Author
**Abdulkadir Turan** - Distributed Systems Engineer

## 📜 License
MIT License.
