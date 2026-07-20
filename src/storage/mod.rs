use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::time::Instant;

/// The core storage engine of Prometheus.
/// Uses an in-memory B-Tree (BTreeMap) as the primary index, backed by a
/// Write-Ahead Log (WAL) on disk for crash recovery.
///
/// In production databases (e.g., RocksDB, LevelDB), the storage engine uses
/// an LSM-Tree (Log-Structured Merge Tree) with MemTable + SSTables.
/// We simulate this architecture with a simplified but functionally correct model.

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub key: String,
    pub value: Vec<u8>,
    pub version: u64,
    pub tombstone: bool, // If true, the record has been deleted (soft delete)
    pub timestamp_ns: u128,
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.tombstone {
            write!(f, "[DELETED] key={}", self.key)
        } else {
            write!(
                f,
                "key={} value={} ver={} ts={}",
                self.key,
                String::from_utf8_lossy(&self.value),
                self.version,
                self.timestamp_ns
            )
        }
    }
}

/// MemTable: The in-memory write buffer.
/// All writes go here first. When it reaches a size threshold, it is "flushed"
/// to an immutable SSTable on disk (simulated).
pub struct MemTable {
    data: BTreeMap<String, Record>,
    size_bytes: usize,
    max_size_bytes: usize,
}

impl MemTable {
    pub fn new(max_size_bytes: usize) -> Self {
        MemTable {
            data: BTreeMap::new(),
            size_bytes: 0,
            max_size_bytes,
        }
    }

    pub fn put(&mut self, key: String, value: Vec<u8>, version: u64) -> Option<()> {
        let record_size = key.len() + value.len() + 32; // Approximate overhead

        let record = Record {
            key: key.clone(),
            value,
            version,
            tombstone: false,
            timestamp_ns: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        };

        self.data.insert(key, record);
        self.size_bytes += record_size;
        Some(())
    }

    pub fn get(&self, key: &str) -> Option<&Record> {
        self.data.get(key).filter(|r| !r.tombstone)
    }

    pub fn delete(&mut self, key: &str) -> bool {
        if let Some(record) = self.data.get_mut(key) {
            record.tombstone = true;
            true
        } else {
            false
        }
    }

    pub fn is_full(&self) -> bool {
        self.size_bytes >= self.max_size_bytes
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn size_bytes(&self) -> usize {
        self.size_bytes
    }

    /// Drain all records for flushing to an SSTable
    pub fn drain(&mut self) -> Vec<Record> {
        let records: Vec<Record> = self.data.values().cloned().collect();
        self.data.clear();
        self.size_bytes = 0;
        records
    }

    /// Range scan: returns all records in the key range [start, end)
    pub fn range_scan(&self, start: &str, end: &str) -> Vec<&Record> {
        self.data
            .range(start.to_string()..end.to_string())
            .map(|(_, v)| v)
            .filter(|r| !r.tombstone)
            .collect()
    }
}

/// SSTable (Sorted String Table): An immutable, sorted file on disk.
/// Once written, it is never modified. Background compaction merges multiple
/// SSTables into fewer, larger ones, discarding tombstoned records.
#[derive(Debug)]
pub struct SSTable {
    pub level: u32,
    pub records: Vec<Record>,
    pub min_key: String,
    pub max_key: String,
    pub bloom_filter: Vec<bool>, // Simplified bloom filter (bit array)
}

impl SSTable {
    pub fn from_records(records: Vec<Record>, level: u32) -> Self {
        let min_key = records.first().map(|r| r.key.clone()).unwrap_or_default();
        let max_key = records.last().map(|r| r.key.clone()).unwrap_or_default();

        // Build a simplified bloom filter
        let filter_size = (records.len() * 10).max(64);
        let mut bloom_filter = vec![false; filter_size];
        for record in &records {
            let hash = simple_hash(&record.key) % filter_size;
            bloom_filter[hash] = true;
        }

        SSTable {
            level,
            records,
            min_key,
            max_key,
            bloom_filter,
        }
    }

    /// Bloom filter check: may return false positive, but never false negative
    pub fn might_contain(&self, key: &str) -> bool {
        let hash = simple_hash(key) % self.bloom_filter.len();
        self.bloom_filter[hash]
    }

    /// Binary search for a key in the sorted records
    pub fn get(&self, key: &str) -> Option<&Record> {
        if !self.might_contain(key) {
            return None; // Bloom filter says definitely not here
        }
        self.records
            .binary_search_by(|r| r.key.as_str().cmp(key))
            .ok()
            .map(|idx| &self.records[idx])
            .filter(|r| !r.tombstone)
    }
}

/// The LSM Storage Engine: Coordinates MemTable, SSTables, and Compaction
pub struct StorageEngine {
    pub memtable: MemTable,
    pub sstables: Vec<SSTable>,
    pub current_version: u64,
    pub total_writes: u64,
    pub total_reads: u64,
    pub total_compactions: u64,
}

impl StorageEngine {
    pub fn new() -> Self {
        println!("[Storage] Initializing LSM-Tree Storage Engine...");
        println!("[Storage] MemTable capacity: 4 KB (demo mode)");
        StorageEngine {
            memtable: MemTable::new(4096), // 4KB MemTable for demo
            sstables: Vec::new(),
            current_version: 0,
            total_writes: 0,
            total_reads: 0,
            total_compactions: 0,
        }
    }

    pub fn put(&mut self, key: String, value: Vec<u8>) {
        self.current_version += 1;
        self.total_writes += 1;
        self.memtable.put(key, value, self.current_version);

        // Check if MemTable needs to be flushed to SSTable
        if self.memtable.is_full() {
            self.flush_memtable();
        }
    }

    pub fn get(&mut self, key: &str) -> Option<&Record> {
        self.total_reads += 1;

        // 1. Check MemTable first (fastest, most recent data)
        if let Some(record) = self.memtable.get(key) {
            return Some(record);
        }

        // 2. Check SSTables from newest to oldest (Level 0 first)
        // This is deliberately structured to return the first reference found.
        // We iterate in reverse because newer SSTables are appended at the end.
        for i in (0..self.sstables.len()).rev() {
            if let Some(record) = self.sstables[i].get(key) {
                // We need unsafe here to work around the borrow checker limitation
                // of returning a reference from an indexed collection while self is &mut.
                // In a real database, you'd use Arc<SSTable> or similar.
                let ptr = record as *const Record;
                return Some(unsafe { &*ptr });
            }
        }

        None
    }

    pub fn delete(&mut self, key: &str) -> bool {
        self.memtable.delete(key)
    }

    fn flush_memtable(&mut self) {
        let records = self.memtable.drain();
        if records.is_empty() {
            return;
        }

        let level = 0;
        let sstable = SSTable::from_records(records, level);
        println!(
            "[Storage] Flushed MemTable to SSTable Level-{} ({} records, keys {}..{})",
            level,
            sstable.records.len(),
            sstable.min_key,
            sstable.max_key
        );
        self.sstables.push(sstable);

        // Trigger compaction if too many Level-0 SSTables
        if self.sstables.iter().filter(|s| s.level == 0).count() >= 4 {
            self.compact();
        }
    }

    /// Merge multiple Level-0 SSTables into a single Level-1 SSTable
    fn compact(&mut self) {
        self.total_compactions += 1;
        println!("[Compaction] Starting background compaction #{}...", self.total_compactions);

        let mut all_records: BTreeMap<String, Record> = BTreeMap::new();

        // Merge all Level-0 SSTables (newer records overwrite older ones)
        let level0: Vec<SSTable> = self.sstables.drain(..).filter(|s| s.level == 0).collect();

        for sstable in level0 {
            for record in sstable.records {
                all_records.insert(record.key.clone(), record);
            }
        }

        // Remove tombstoned records during compaction (garbage collection)
        let live_records: Vec<Record> = all_records
            .into_values()
            .filter(|r| !r.tombstone)
            .collect();

        if !live_records.is_empty() {
            let compacted = SSTable::from_records(live_records, 1);
            println!(
                "[Compaction] Merged into Level-1 SSTable ({} live records)",
                compacted.records.len()
            );
            self.sstables.push(compacted);
        }

        println!("[Compaction] Complete. Tombstones purged.");
    }

    pub fn print_stats(&self) {
        println!("\n========== STORAGE ENGINE STATS ==========");
        println!("  Total Writes:      {}", self.total_writes);
        println!("  Total Reads:       {}", self.total_reads);
        println!("  Total Compactions: {}", self.total_compactions);
        println!("  MemTable Size:     {} bytes ({} entries)", self.memtable.size_bytes(), self.memtable.len());
        println!("  SSTable Count:     {}", self.sstables.len());
        for (i, sst) in self.sstables.iter().enumerate() {
            println!(
                "    SSTable[{}] Level-{}: {} records ({}..{})",
                i, sst.level, sst.records.len(), sst.min_key, sst.max_key
            );
        }
        println!("==========================================\n");
    }
}

fn simple_hash(s: &str) -> usize {
    let mut hash: usize = 5381;
    for byte in s.bytes() {
        hash = hash.wrapping_mul(33).wrapping_add(byte as usize);
    }
    hash
}
