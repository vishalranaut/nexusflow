//! Durable Write-Ahead Log (WAL) with CRC32 checksums, in-memory TableStore
//! with secondary HashIndex and BTreeIndex, snapshots, and compaction.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};

use crate::json_codec::{parse_json, record_to_json, to_json};
use crate::types::{
    current_timestamp_ms, EngineError, EngineResult, Record, Schema, Value,
};

const WAL_MAGIC: &[u8; 4] = b"NFWL";
const WAL_VERSION: u8 = 1;
const SNAPSHOT_FILE: &str = "snapshot.nfx";
const WAL_FILE: &str = "wal.log";

/// Precomputed IEEE 802.3 CRC-32 lookup table (polynomial `0xEDB88320`).
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Computes the IEEE 802.3 CRC-32 checksum of `data`.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[idx];
    }
    !crc
}

/// Operation code recorded in a [`WalEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WalOp {
    CreateTable = 1,
    Insert = 2,
    Update = 3,
    Delete = 4,
    Checkpoint = 5,
}

impl WalOp {
    fn from_u8(v: u8) -> EngineResult<Self> {
        match v {
            1 => Ok(Self::CreateTable),
            2 => Ok(Self::Insert),
            3 => Ok(Self::Update),
            4 => Ok(Self::Delete),
            5 => Ok(Self::Checkpoint),
            other => Err(EngineError::StorageError(format!(
                "unknown WAL opcode {other}"
            ))),
        }
    }
}

/// Decoded Write-Ahead Log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalEntry {
    /// Monotonic Log Sequence Number.
    pub lsn: u64,
    /// Entry creation timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: u64,
    /// Target table name.
    pub table: String,
    /// Mutation operation type.
    pub op: WalOp,
    /// Target record ID (0 for table-level ops).
    pub record_id: u64,
    /// UTF-8 JSON payload bytes.
    pub payload: Vec<u8>,
}

/// Binary, CRC32-protected Write-Ahead Log backed by a file on disk.
pub struct WriteAheadLog {
    path: PathBuf,
    writer: BufWriter<File>,
    next_lsn: u64,
}

impl WriteAheadLog {
    /// Opens or creates a WAL file at `path`, scanning existing entries to determine the next LSN.
    pub fn open(path: impl AsRef<Path>) -> EngineResult<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let existing_entries = if path.exists() {
            read_wal_file(&path)?
        } else {
            Vec::new()
        };
        let next_lsn = existing_entries
            .last()
            .map(|e| e.lsn.saturating_add(1))
            .unwrap_or(1);

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;

        Ok(Self {
            path,
            writer: BufWriter::new(file),
            next_lsn,
        })
    }

    /// Returns the filesystem path of this WAL.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the next LSN that will be assigned.
    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    /// Appends a framed, CRC32-checksummed entry to the WAL and flushes the buffer.
    pub fn append(
        &mut self,
        table: &str,
        op: WalOp,
        record_id: u64,
        payload: &[u8],
    ) -> EngineResult<u64> {
        let table_bytes = table.as_bytes();
        if table_bytes.len() > u16::MAX as usize {
            return Err(EngineError::InvalidInput("table name too long for WAL".into()));
        }
        if payload.len() > u32::MAX as usize {
            return Err(EngineError::InvalidInput("payload too large for WAL".into()));
        }

        let lsn = self.next_lsn;
        let ts = current_timestamp_ms();
        let mut frame = Vec::with_capacity(4 + 1 + 1 + 8 + 8 + 8 + 2 + 4 + table_bytes.len() + payload.len() + 4);
        frame.extend_from_slice(WAL_MAGIC);
        frame.push(WAL_VERSION);
        frame.push(op as u8);
        frame.extend_from_slice(&lsn.to_le_bytes());
        frame.extend_from_slice(&ts.to_le_bytes());
        frame.extend_from_slice(&record_id.to_le_bytes());
        frame.extend_from_slice(&(table_bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(table_bytes);
        frame.extend_from_slice(payload);

        let checksum = crc32(&frame);
        frame.extend_from_slice(&checksum.to_le_bytes());

        self.writer.write_all(&frame)?;
        self.writer.flush()?;
        self.next_lsn = lsn.saturating_add(1);
        Ok(lsn)
    }

    /// Reads and validates all entries currently stored in the WAL file.
    pub fn read_all(&self) -> EngineResult<Vec<WalEntry>> {
        read_wal_file(&self.path)
    }

    /// Flushes and fsyncs the WAL file to disk.
    pub fn sync(&mut self) -> EngineResult<()> {
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        Ok(())
    }

    /// Truncates the WAL file (typically after a snapshot/compaction) and resets LSN.
    pub fn truncate(&mut self) -> EngineResult<()> {
        self.writer.flush()?;
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        file.sync_all()?;
        let reopened = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(reopened);
        Ok(())
    }
}

fn read_wal_file(path: &Path) -> EngineResult<Vec<WalEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut entries = Vec::new();

    while reader.stream_position()? < file_len {
        let mut header = [0u8; 36]; // 4 + 1 + 1 + 8 + 8 + 8 + 2 + 4
        if let Err(e) = reader.read_exact(&mut header) {
            return Err(EngineError::StorageError(format!(
                "truncated WAL header: {e}"
            )));
        }
        if &header[0..4] != WAL_MAGIC {
            return Err(EngineError::StorageError("invalid WAL magic bytes".into()));
        }
        if header[4] != WAL_VERSION {
            return Err(EngineError::StorageError(format!(
                "unsupported WAL version {}",
                header[4]
            )));
        }
        let op = WalOp::from_u8(header[5])?;
        let lsn = u64::from_le_bytes(header[6..14].try_into().unwrap());
        let timestamp_ms = u64::from_le_bytes(header[14..22].try_into().unwrap());
        let record_id = u64::from_le_bytes(header[22..30].try_into().unwrap());
        let table_len = u16::from_le_bytes(header[30..32].try_into().unwrap()) as usize;
        let payload_len = u32::from_le_bytes(header[32..36].try_into().unwrap()) as usize;

        let mut body = vec![0u8; table_len + payload_len];
        reader.read_exact(&mut body).map_err(|e| {
            EngineError::StorageError(format!("truncated WAL body at LSN {lsn}: {e}"))
        })?;

        let mut crc_bytes = [0u8; 4];
        reader.read_exact(&mut crc_bytes).map_err(|e| {
            EngineError::StorageError(format!("missing WAL CRC at LSN {lsn}: {e}"))
        })?;
        let expected_crc = u32::from_le_bytes(crc_bytes);

        let mut check_buf = Vec::with_capacity(36 + body.len());
        check_buf.extend_from_slice(&header);
        check_buf.extend_from_slice(&body);
        let actual_crc = crc32(&check_buf);
        if actual_crc != expected_crc {
            return Err(EngineError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }

        let table = String::from_utf8(body[..table_len].to_vec())
            .map_err(|_| EngineError::StorageError("invalid UTF-8 table name in WAL".into()))?;
        let payload = body[table_len..].to_vec();

        entries.push(WalEntry {
            lsn,
            timestamp_ms,
            table,
            op,
            record_id,
            payload,
        });
    }

    Ok(entries)
}

/// Secondary hash index for O(1) equality lookups on a field.
#[derive(Debug, Clone)]
pub struct HashIndex {
    /// Indexed field name.
    pub field: String,
    map: HashMap<Value, BTreeSet<u64>>,
}

impl HashIndex {
    /// Creates an empty hash index on `field`.
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            map: HashMap::new(),
        }
    }

    /// Indexes `record_id` under `value`.
    pub fn insert(&mut self, value: Value, record_id: u64) {
        self.map.entry(value).or_default().insert(record_id);
    }

    /// Removes `record_id` from the index bucket for `value`.
    pub fn remove(&mut self, value: &Value, record_id: u64) {
        if let Some(ids) = self.map.get_mut(value) {
            ids.remove(&record_id);
            if ids.is_empty() {
                self.map.remove(value);
            }
        }
    }

    /// Returns all record IDs whose indexed field equals `value`.
    pub fn lookup(&self, value: &Value) -> Vec<u64> {
        self.map
            .get(value)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }
}

/// Secondary B-Tree index supporting both equality and ordered range queries.
#[derive(Debug, Clone)]
pub struct BTreeIndex {
    /// Indexed field name.
    pub field: String,
    map: BTreeMap<Value, BTreeSet<u64>>,
}

impl BTreeIndex {
    /// Creates an empty B-Tree index on `field`.
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            map: BTreeMap::new(),
        }
    }

    /// Indexes `record_id` under `value`.
    pub fn insert(&mut self, value: Value, record_id: u64) {
        self.map.entry(value).or_default().insert(record_id);
    }

    /// Removes `record_id` from the index bucket for `value`.
    pub fn remove(&mut self, value: &Value, record_id: u64) {
        if let Some(ids) = self.map.get_mut(value) {
            ids.remove(&record_id);
            if ids.is_empty() {
                self.map.remove(value);
            }
        }
    }

    /// Returns all record IDs whose indexed field equals `value`.
    pub fn lookup(&self, value: &Value) -> Vec<u64> {
        self.map
            .get(value)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Returns all record IDs with indexed field in `[low, high]` inclusive.
    pub fn range(&self, low: &Value, high: &Value) -> Vec<u64> {
        if low > high {
            return Vec::new();
        }
        let mut out = Vec::new();
        for (_, ids) in self.map.range((Bound::Included(low), Bound::Included(high))) {
            out.extend(ids.iter().copied());
        }
        out
    }
}

/// In-memory table with optional schema enforcement and secondary indexes.
#[derive(Debug, Clone)]
pub struct Table {
    /// Table name.
    pub name: String,
    /// Optional schema validated on insert/update.
    pub schema: Option<Schema>,
    records: BTreeMap<u64, Record>,
    next_id: u64,
    hash_indexes: HashMap<String, HashIndex>,
    btree_indexes: HashMap<String, BTreeIndex>,
}

impl Table {
    /// Creates a new empty table.
    pub fn new(name: impl Into<String>, schema: Option<Schema>) -> Self {
        Self {
            name: name.into(),
            schema,
            records: BTreeMap::new(),
            next_id: 1,
            hash_indexes: HashMap::new(),
            btree_indexes: HashMap::new(),
        }
    }

    /// Number of records currently in the table.
    pub fn len(&self) -> usize {
        self.records.len()
    }

    /// Returns `true` if the table has no records.
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Inserts a record, assigning an auto-incrementing ID if `record.id` is `None`.
    pub fn insert(&mut self, mut record: Record) -> EngineResult<u64> {
        if let Some(schema) = &self.schema {
            schema.validate(&record)?;
        }
        let id = match record.id {
            Some(explicit) => {
                if self.records.contains_key(&explicit) {
                    return Err(EngineError::AlreadyExists(format!(
                        "record {explicit} already exists in table '{}'",
                        self.name
                    )));
                }
                if explicit >= self.next_id {
                    self.next_id = explicit.saturating_add(1);
                }
                explicit
            }
            None => {
                let assigned = self.next_id;
                self.next_id = self.next_id.saturating_add(1);
                assigned
            }
        };
        record.id = Some(id);
        self.index_record(id, &record);
        self.records.insert(id, record);
        Ok(id)
    }

    /// Retrieves a record by primary ID.
    pub fn get(&self, id: u64) -> Option<&Record> {
        self.records.get(&id)
    }

    /// Replaces an existing record by ID, updating all secondary indexes.
    pub fn update(&mut self, id: u64, mut record: Record) -> EngineResult<()> {
        if let Some(schema) = &self.schema {
            schema.validate(&record)?;
        }
        let old = self.records.get(&id).cloned().ok_or_else(|| {
            EngineError::NotFound(format!("record {id} not found in table '{}'", self.name))
        })?;
        self.unindex_record(id, &old);
        record.id = Some(id);
        self.index_record(id, &record);
        self.records.insert(id, record);
        Ok(())
    }

    /// Deletes a record by ID, returning `true` if it existed.
    pub fn delete(&mut self, id: u64) -> bool {
        if let Some(old) = self.records.remove(&id) {
            self.unindex_record(id, &old);
            true
        } else {
            false
        }
    }

    /// Returns all records in primary ID order.
    pub fn scan(&self) -> Vec<Record> {
        self.records.values().cloned().collect()
    }

    /// Builds a secondary [`HashIndex`] on `field` over existing records.
    pub fn create_hash_index(&mut self, field: impl Into<String>) {
        let field = field.into();
        let mut idx = HashIndex::new(field.clone());
        for (&id, rec) in &self.records {
            let val = rec.get_path(&field).cloned().unwrap_or(Value::Null);
            idx.insert(val, id);
        }
        self.hash_indexes.insert(field, idx);
    }

    /// Builds a secondary [`BTreeIndex`] on `field` over existing records.
    pub fn create_btree_index(&mut self, field: impl Into<String>) {
        let field = field.into();
        let mut idx = BTreeIndex::new(field.clone());
        for (&id, rec) in &self.records {
            let val = rec.get_path(&field).cloned().unwrap_or(Value::Null);
            idx.insert(val, id);
        }
        self.btree_indexes.insert(field, idx);
    }

    /// Looks up records where `field == value`, using a HashIndex or BTreeIndex if present.
    pub fn lookup_eq(&self, field: &str, value: &Value) -> Vec<Record> {
        if let Some(idx) = self.hash_indexes.get(field) {
            return idx
                .lookup(value)
                .into_iter()
                .filter_map(|id| self.records.get(&id).cloned())
                .collect();
        }
        if let Some(idx) = self.btree_indexes.get(field) {
            return idx
                .lookup(value)
                .into_iter()
                .filter_map(|id| self.records.get(&id).cloned())
                .collect();
        }
        self.records
            .values()
            .filter(|r| r.get_path(field) == Some(value))
            .cloned()
            .collect()
    }

    /// Looks up records where `low <= field <= high`, using a BTreeIndex if present.
    pub fn lookup_range(&self, field: &str, low: &Value, high: &Value) -> Vec<Record> {
        if let Some(idx) = self.btree_indexes.get(field) {
            return idx
                .range(low, high)
                .into_iter()
                .filter_map(|id| self.records.get(&id).cloned())
                .collect();
        }
        self.records
            .values()
            .filter(|r| match r.get_path(field) {
                Some(v) => v >= low && v <= high,
                None => false,
            })
            .cloned()
            .collect()
    }

    fn index_record(&mut self, id: u64, record: &Record) {
        for (field, idx) in &mut self.hash_indexes {
            let val = record.get_path(field).cloned().unwrap_or(Value::Null);
            idx.insert(val, id);
        }
        for (field, idx) in &mut self.btree_indexes {
            let val = record.get_path(field).cloned().unwrap_or(Value::Null);
            idx.insert(val, id);
        }
    }

    fn unindex_record(&mut self, id: u64, record: &Record) {
        for (field, idx) in &mut self.hash_indexes {
            let val = record.get_path(field).cloned().unwrap_or(Value::Null);
            idx.remove(&val, id);
        }
        for (field, idx) in &mut self.btree_indexes {
            let val = record.get_path(field).cloned().unwrap_or(Value::Null);
            idx.remove(&val, id);
        }
    }
}

/// Multi-table storage manager with optional WAL durability, snapshots, and compaction.
pub struct TableStore {
    tables: BTreeMap<String, Table>,
    data_dir: Option<PathBuf>,
    wal: Option<WriteAheadLog>,
}

impl TableStore {
    /// Creates a pure in-memory [`TableStore`] without disk persistence.
    pub fn in_memory() -> Self {
        Self {
            tables: BTreeMap::new(),
            data_dir: None,
            wal: None,
        }
    }

    /// Opens a durable [`TableStore`] backed by `dir`, recovering from snapshot + WAL.
    pub fn open(dir: impl AsRef<Path>) -> EngineResult<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let wal = WriteAheadLog::open(dir.join(WAL_FILE))?;
        let mut store = Self {
            tables: BTreeMap::new(),
            data_dir: Some(dir),
            wal: Some(wal),
        };
        store.recover()?;
        Ok(store)
    }

    /// Creates a new table; returns an error if it already exists.
    pub fn create_table(&mut self, name: &str, schema: Option<Schema>) -> EngineResult<()> {
        if self.tables.contains_key(name) {
            return Err(EngineError::AlreadyExists(format!(
                "table '{name}' already exists"
            )));
        }
        if let Some(wal) = &mut self.wal {
            wal.append(name, WalOp::CreateTable, 0, b"{}")?;
        }
        self.tables.insert(name.to_string(), Table::new(name, schema));
        Ok(())
    }

    /// Creates a table if it does not already exist.
    pub fn ensure_table(&mut self, name: &str) -> EngineResult<()> {
        if !self.tables.contains_key(name) {
            self.create_table(name, None)?;
        }
        Ok(())
    }

    /// Returns sorted table names.
    pub fn table_names(&self) -> Vec<String> {
        self.tables.keys().cloned().collect()
    }

    /// Returns the number of rows in `table`.
    pub fn table_len(&self, table: &str) -> EngineResult<usize> {
        self.tables
            .get(table)
            .map(Table::len)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))
    }

    /// Inserts a record into `table`, logging to WAL if durable.
    pub fn insert(&mut self, table: &str, record: Record) -> EngineResult<u64> {
        let tbl = self
            .tables
            .get_mut(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        let id = tbl.insert(record)?;
        if let Some(wal) = &mut self.wal {
            let stored = tbl.get(id).expect("just inserted");
            let json = record_to_json(stored, false);
            wal.append(table, WalOp::Insert, id, json.as_bytes())?;
        }
        Ok(id)
    }

    /// Retrieves a record by ID from `table`.
    pub fn get(&self, table: &str, id: u64) -> EngineResult<Option<Record>> {
        let tbl = self
            .tables
            .get(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        Ok(tbl.get(id).cloned())
    }

    /// Updates an existing record in `table`, logging to WAL if durable.
    pub fn update(&mut self, table: &str, id: u64, record: Record) -> EngineResult<()> {
        let tbl = self
            .tables
            .get_mut(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        tbl.update(id, record)?;
        if let Some(wal) = &mut self.wal {
            let stored = tbl.get(id).expect("just updated");
            let json = record_to_json(stored, false);
            wal.append(table, WalOp::Update, id, json.as_bytes())?;
        }
        Ok(())
    }

    /// Deletes a record by ID from `table`, logging to WAL if durable.
    pub fn delete(&mut self, table: &str, id: u64) -> EngineResult<bool> {
        let tbl = self
            .tables
            .get_mut(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        let deleted = tbl.delete(id);
        if deleted {
            if let Some(wal) = &mut self.wal {
                wal.append(table, WalOp::Delete, id, b"{}")?;
            }
        }
        Ok(deleted)
    }

    /// Scans all records in `table`.
    pub fn scan(&self, table: &str) -> EngineResult<Vec<Record>> {
        let tbl = self
            .tables
            .get(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        Ok(tbl.scan())
    }

    /// Creates a secondary [`HashIndex`] on `table.field`.
    pub fn create_hash_index(&mut self, table: &str, field: &str) -> EngineResult<()> {
        let tbl = self
            .tables
            .get_mut(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        tbl.create_hash_index(field);
        Ok(())
    }

    /// Creates a secondary [`BTreeIndex`] on `table.field`.
    pub fn create_btree_index(&mut self, table: &str, field: &str) -> EngineResult<()> {
        let tbl = self
            .tables
            .get_mut(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        tbl.create_btree_index(field);
        Ok(())
    }

    /// Performs an indexed equality lookup on `table.field`.
    pub fn lookup_eq(&self, table: &str, field: &str, value: &Value) -> EngineResult<Vec<Record>> {
        let tbl = self
            .tables
            .get(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        Ok(tbl.lookup_eq(field, value))
    }

    /// Performs an indexed range lookup on `table.field`.
    pub fn lookup_range(
        &self,
        table: &str,
        field: &str,
        low: &Value,
        high: &Value,
    ) -> EngineResult<Vec<Record>> {
        let tbl = self
            .tables
            .get(table)
            .ok_or_else(|| EngineError::NotFound(format!("table '{table}' not found")))?;
        Ok(tbl.lookup_range(field, low, high))
    }

    /// Writes a CRC32-verified snapshot of all tables to disk.
    pub fn snapshot(&mut self) -> EngineResult<PathBuf> {
        let dir = self.data_dir.as_ref().ok_or_else(|| {
            EngineError::StorageError("cannot snapshot an in-memory TableStore".into())
        })?;
        let snap_path = dir.join(SNAPSHOT_FILE);
        let tmp_path = dir.join("snapshot.nfx.tmp");

        let mut root = BTreeMap::new();
        for (name, tbl) in &self.tables {
            let mut rows_arr = Vec::with_capacity(tbl.len());
            for (&id, rec) in &tbl.records {
                let mut entry = BTreeMap::new();
                entry.insert("id".to_string(), Value::Int(id as i64));
                entry.insert("ts".to_string(), Value::Int(rec.timestamp_ms as i64));
                entry.insert("fields".to_string(), rec.to_value());
                rows_arr.push(Value::Object(entry));
            }
            root.insert(name.clone(), Value::Array(rows_arr));
        }
        let json_bytes = to_json(&Value::Object(root)).into_bytes();
        let checksum = crc32(&json_bytes);

        let mut file = BufWriter::new(File::create(&tmp_path)?);
        file.write_all(b"NFSN")?;
        file.write_all(&checksum.to_le_bytes())?;
        file.write_all(&(json_bytes.len() as u64).to_le_bytes())?;
        file.write_all(&json_bytes)?;
        file.flush()?;
        file.get_ref().sync_all()?;
        drop(file);

        fs::rename(&tmp_path, &snap_path)?;
        Ok(snap_path)
    }

    /// Snapshots all current state and truncates the WAL, returning total compacted records.
    pub fn compact(&mut self) -> EngineResult<usize> {
        let _ = self.snapshot()?;
        if let Some(wal) = &mut self.wal {
            wal.truncate()?;
        }
        let total: usize = self.tables.values().map(Table::len).sum();
        Ok(total)
    }

    /// Recovers state from the latest snapshot (if any) and replays all WAL entries.
    pub fn recover(&mut self) -> EngineResult<usize> {
        let Some(dir) = self.data_dir.clone() else {
            return Ok(0);
        };
        self.tables.clear();
        let mut replayed = 0usize;

        let snap_path = dir.join(SNAPSHOT_FILE);
        if snap_path.exists() {
            let bytes = fs::read(&snap_path)?;
            if bytes.len() < 16 || &bytes[0..4] != b"NFSN" {
                return Err(EngineError::StorageError("invalid snapshot header".into()));
            }
            let expected_crc = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
            let payload_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
            if bytes.len() < 16 + payload_len {
                return Err(EngineError::StorageError("truncated snapshot payload".into()));
            }
            let payload = &bytes[16..16 + payload_len];
            let actual_crc = crc32(payload);
            if actual_crc != expected_crc {
                return Err(EngineError::ChecksumMismatch {
                    expected: expected_crc,
                    actual: actual_crc,
                });
            }
            let json_str = std::str::from_utf8(payload)
                .map_err(|_| EngineError::StorageError("invalid UTF-8 in snapshot".into()))?;
            let root = parse_json(json_str)?;
            if let Value::Object(map) = root {
                for (table_name, rows_val) in map {
                    let mut tbl = Table::new(&table_name, None);
                    if let Value::Array(rows) = rows_val {
                        for row_val in rows {
                            if let Value::Object(row_obj) = row_val {
                                let id = row_obj.get("id").and_then(|v| v.as_i64()).unwrap_or(0) as u64;
                                let ts = row_obj.get("ts").and_then(|v| v.as_i64()).unwrap_or(0) as u64;
                                if let Some(fields_val) = row_obj.get("fields") {
                                    let mut rec = Record::from_value(fields_val)?;
                                    rec.id = Some(id);
                                    rec.timestamp_ms = ts;
                                    tbl.insert(rec)?;
                                    replayed += 1;
                                }
                            }
                        }
                    }
                    self.tables.insert(table_name, tbl);
                }
            }
        }

        if let Some(wal) = &self.wal {
            let entries = wal.read_all()?;
            for entry in entries {
                replayed += 1;
                match entry.op {
                    WalOp::CreateTable => {
                        self.tables
                            .entry(entry.table.clone())
                            .or_insert_with(|| Table::new(&entry.table, None));
                    }
                    WalOp::Insert => {
                        let tbl = self
                            .tables
                            .entry(entry.table.clone())
                            .or_insert_with(|| Table::new(&entry.table, None));
                        let json_str = std::str::from_utf8(&entry.payload).map_err(|_| {
                            EngineError::StorageError("invalid UTF-8 in WAL payload".into())
                        })?;
                        let mut rec = Record::from_value(&parse_json(json_str)?)?;
                        rec.id = Some(entry.record_id);
                        rec.timestamp_ms = entry.timestamp_ms;
                        tbl.insert(rec)?;
                    }
                    WalOp::Update => {
                        if let Some(tbl) = self.tables.get_mut(&entry.table) {
                            let json_str = std::str::from_utf8(&entry.payload).map_err(|_| {
                                EngineError::StorageError("invalid UTF-8 in WAL payload".into())
                            })?;
                            let mut rec = Record::from_value(&parse_json(json_str)?)?;
                            rec.id = Some(entry.record_id);
                            rec.timestamp_ms = entry.timestamp_ms;
                            tbl.update(entry.record_id, rec)?;
                        }
                    }
                    WalOp::Delete => {
                        if let Some(tbl) = self.tables.get_mut(&entry.table) {
                            tbl.delete(entry.record_id);
                        }
                    }
                    WalOp::Checkpoint => {}
                }
            }
        }

        Ok(replayed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_known_vector() {
        // Standard IEEE 802.3 CRC32("123456789") == 0xCBF43926
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn table_indexes_and_range_queries() {
        let mut tbl = Table::new("users", None);
        tbl.create_hash_index("role");
        tbl.create_btree_index("age");

        tbl.insert(Record::new().with_field("role", "admin").with_field("age", 30))
            .unwrap();
        tbl.insert(Record::new().with_field("role", "user").with_field("age", 22))
            .unwrap();
        tbl.insert(Record::new().with_field("role", "admin").with_field("age", 40))
            .unwrap();

        let admins = tbl.lookup_eq("role", &Value::Str("admin".into()));
        assert_eq!(admins.len(), 2);

        let mid = tbl.lookup_range("age", &Value::Int(25), &Value::Int(35));
        assert_eq!(mid.len(), 1);
        assert_eq!(mid[0].get("age"), Some(&Value::Int(30)));
    }
}
