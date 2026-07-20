use std::fs::{File, OpenOptions};
use std::io::{self, Write, Read};
use std::path::Path;

/// Write-Ahead Log (WAL)
/// In a crash-resilient database, all mutations are appended to the WAL on disk
/// *before* they are applied to the in-memory data structures (MemTable).
/// If the server crashes, the WAL is replayed to restore the MemTable.

pub struct Wal {
    file: File,
}

impl Wal {
    pub fn new<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        
        println!("[WAL] Opened Write-Ahead Log at {:?}", path.as_ref());
        Ok(Wal { file })
    }

    /// Append a log entry. In a real system, this would fsync() to guarantee durability.
    pub fn append(&mut self, key: &str, value: &[u8], is_delete: bool) -> io::Result<()> {
        let op = if is_delete { "DEL" } else { "PUT" };
        let entry = format!("{}:{}:{:?}\n", op, key, value);
        self.file.write_all(entry.as_bytes())?;
        // self.file.sync_data()?; // Omitted for performance simulation
        Ok(())
    }

    /// Read the WAL to recover state (simulated)
    pub fn recover(&mut self) -> io::Result<usize> {
        let mut contents = String::new();
        self.file.read_to_string(&mut contents)?;
        
        let lines: Vec<&str> = contents.lines().collect();
        println!("[WAL] Recovered {} operations from log.", lines.len());
        Ok(lines.len())
    }
}
