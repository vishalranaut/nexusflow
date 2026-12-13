use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;

use nexusflow_engine::metrics::{
    Ewma, Histogram, MetricsRegistry, SlidingWindowCounter, ZScoreDetector,
};
use nexusflow_engine::storage::{crc32, TableStore, WalOp, WriteAheadLog};
use nexusflow_engine::types::{current_timestamp_ms, EngineError, Record, Value};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexusflow_test_{label}_{}_{}",
        std::process::id(),
        current_timestamp_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn wal_recovery_snapshot_and_compaction_roundtrip() {
    let dir = temp_dir("wal_recover");

    {
        let mut store = TableStore::open(&dir).unwrap();
        store.create_table("orders", None).unwrap();
        let id1 = store
            .insert(
                "orders",
                Record::new().with_field("item", "laptop").with_field("qty", 1),
            )
            .unwrap();
        let id2 = store
            .insert(
                "orders",
                Record::new().with_field("item", "mouse").with_field("qty", 3),
            )
            .unwrap();
        store
            .update(
                "orders",
                id1,
                Record::new().with_field("item", "laptop").with_field("qty", 2),
            )
            .unwrap();
        assert!(store.delete("orders", id2).unwrap());
    }

    // Reopen and verify WAL replay reconstructs exact state
    {
        let mut store = TableStore::open(&dir).unwrap();
        assert_eq!(store.table_len("orders").unwrap(), 1);
        let rec = store.get("orders", 1).unwrap().unwrap();
        assert_eq!(rec.get("qty"), Some(&Value::Int(2)));
        assert!(store.get("orders", 2).unwrap().is_none());

        // Compact into snapshot and truncate WAL
        let compacted = store.compact().unwrap();
        assert_eq!(compacted, 1);
        assert_eq!(fs::metadata(dir.join("wal.log")).unwrap().len(), 0);

        // Insert another record after compaction
        store
            .insert(
                "orders",
                Record::new().with_field("item", "desk").with_field("qty", 1),
            )
            .unwrap();
    }

    // Reopen again: loads snapshot + replays post-compaction WAL
    {
        let store = TableStore::open(&dir).unwrap();
        assert_eq!(store.table_len("orders").unwrap(), 2);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn wal_detects_crc32_corruption() {
    let dir = temp_dir("wal_corrupt");
    let wal_path = dir.join("wal.log");

    {
        let mut wal = WriteAheadLog::open(&wal_path).unwrap();
        wal.append("events", WalOp::Insert, 1, b"{\"ok\":true}")
            .unwrap();
    }

    // Flip a byte inside the payload
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&wal_path).unwrap();
        f.seek(SeekFrom::Start(40)).unwrap();
        f.write_all(&[0xFF]).unwrap();
    }

    let res = WriteAheadLog::open(&wal_path);
    assert!(matches!(res, Err(EngineError::ChecksumMismatch { .. })));
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn secondary_hash_and_btree_indexes() {
    let mut store = TableStore::in_memory();
    store.create_table("metrics", None).unwrap();
    store.create_hash_index("metrics", "host").unwrap();
    store.create_btree_index("metrics", "cpu").unwrap();

    store
        .insert(
            "metrics",
            Record::new().with_field("host", "node-1").with_field("cpu", 25.0),
        )
        .unwrap();
    store
        .insert(
            "metrics",
            Record::new().with_field("host", "node-2").with_field("cpu", 72.5),
        )
        .unwrap();
    store
        .insert(
            "metrics",
            Record::new().with_field("host", "node-1").with_field("cpu", 91.0),
        )
        .unwrap();

    let node1 = store
        .lookup_eq("metrics", "host", &Value::Str("node-1".into()))
        .unwrap();
    assert_eq!(node1.len(), 2);

    let hot = store
        .lookup_range("metrics", "cpu", &Value::Float(70.0), &Value::Float(95.0))
        .unwrap();
    assert_eq!(hot.len(), 2);
}

#[test]
fn metrics_histogram_ewma_sliding_window_and_zscore() {
    let mut hist = Histogram::with_hdr_bounds(1.0, 10_000.0, 12);
    for i in 1..=200 {
        hist.record(i as f64);
    }
    let snap = hist.snapshot();
    assert_eq!(snap.count, 200);
    assert!((snap.mean - 100.5).abs() < 1e-6);
    assert!(snap.p50 >= 80.0 && snap.p50 <= 120.0);
    assert!(snap.p99 >= 180.0 && snap.p99 <= 200.0);

    let mut ewma = Ewma::from_half_life(5.0);
    for _ in 0..20 {
        ewma.update(10.0);
    }
    assert!((ewma.get().unwrap() - 10.0).abs() < 1e-6);

    let mut sw = SlidingWindowCounter::new(5_000, 5);
    sw.record(10, 1_000);
    sw.record(15, 4_000);
    assert_eq!(sw.total_in_window(4_000), 25);
    assert!((sw.rate_per_sec(4_000) - 5.0).abs() < 1e-6);

    let mut z = ZScoreDetector::new(2.5, 4);
    for v in [100.0, 101.0, 99.0, 100.5, 99.5] {
        assert!(!z.observe(v).is_anomaly);
    }
    assert!(z.observe(150.0).is_anomaly);

    let reg = MetricsRegistry::new();
    reg.inc_counter("reqs", 3);
    reg.set_gauge("active", 7.0);
    reg.observe_histogram("lat", 12.5);
    reg.update_ewma("ema", 42.0);
    let json = reg.export_json();
    assert_eq!(json.get_path("counters.reqs"), Some(&Value::Int(3)));
    let prom = reg.export_prometheus();
    assert!(prom.contains("reqs 3"));
    assert!(prom.contains("active 7"));
}
