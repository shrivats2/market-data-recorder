use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

use market_data_recorder::adapter::{
    AdapterScratch, VenueEvent, decode_record_payload, decode_record_with_scratch,
};
use market_data_recorder::bench::run_benchmark_suite;
use market_data_recorder::capture::{
    InboundFrame, run_bounded_burst, run_bounded_burst_with_delays,
};
use market_data_recorder::checkpoint::ReplayCheckpoint;
use market_data_recorder::error::RecorderError;
use market_data_recorder::export::export_for_workstation;
use market_data_recorder::live::{LiveCaptureConfig, LivePair, run_live_capture};
use market_data_recorder::oracle::{SlowReferenceOracle, levels_match};
use market_data_recorder::query::{
    AsOfTarget, PASSIVE_QUEUE_NON_CLAIM, SpreadStatus, evaluate_as_of,
    kraken_official_worked_example_json, replay_tape, scan_raw_from_index,
};
use market_data_recorder::reducer::{DualVenueReducer, OrderBook};
use market_data_recorder::tape::{
    SegmentedTapeWriter, SessionManifest, TAPE_FORMAT_VERSION, TAPE_FORMAT_VERSION_V2,
    TAPE_HEADER_LEN, TAPE_MAGIC, TapeRecord, TapeSink, TapeStream, TapeWriter, UnifiedTapeStream,
    read_sparse_index, read_tape_from_offset,
};
use market_data_recorder::types::{
    BookValidity, CLOCK_SAMPLING_POLICY, Channel, FixedPoint, InvalidReason, Venue,
    kraken_checksum_token, parse_rfc3339_ns,
};

fn mk_record(
    ordinal: u64,
    offset: u64,
    receipt_ns: u64,
    venue: Venue,
    channel: Channel,
    raw: &[u8],
) -> TapeRecord {
    TapeRecord {
        raw_offset: offset,
        next_offset: offset + 64 + raw.len() as u64,
        session_id: 1,
        capture_ordinal: ordinal,
        receipt_ns,
        venue_time_ns: None,
        venue,
        channel,
        instrument: "BTC-USDT".into(),
        raw_bytes: raw.to_vec(),
    }
}

fn kraken_book_json_with_valid_crc(
    book_state: &mut OrderBook,
    msg_type: &str,
    bids: &[(&str, &str)],
    asks: &[(&str, &str)],
) -> Vec<u8> {
    let bids_json: Vec<String> = bids
        .iter()
        .map(|(p, q)| format!(r#"{{"price":"{p}","qty":"{q}"}}"#))
        .collect();
    let asks_json: Vec<String> = asks
        .iter()
        .map(|(p, q)| format!(r#"{{"price":"{p}","qty":"{q}"}}"#))
        .collect();

    if msg_type == "snapshot" {
        book_state.clear();
    }
    let pre = format!(
        r#"{{"channel":"book","type":"{msg_type}","data":[{{"symbol":"BTC/USD","bids":[{}],"asks":[{}],"checksum":0}}]}}"#,
        bids_json.join(","),
        asks_json.join(",")
    );
    let parsed = decode_record_payload(Venue::Kraken, Channel::KrakenBook, pre.as_bytes()).unwrap();
    if let VenueEvent::KrakenBook { bids, asks, .. } = parsed {
        book_state.apply_side_updates(true, bids);
        book_state.apply_side_updates(false, asks);
    }
    let crc = book_state.kraken_top10_crc32();
    format!(
        r#"{{"channel":"book","type":"{msg_type}","data":[{{"symbol":"BTC/USD","bids":[{}],"asks":[{}],"checksum":{crc}}}]}}"#,
        bids_json.join(","),
        asks_json.join(",")
    )
    .into_bytes()
}

#[test]
fn fixed_point_and_kraken_token_normalization() {
    let p = FixedPoint::parse("45285.20").unwrap();
    assert_eq!(p.format_canonical(), "45285.2");
    assert!(FixedPoint::parse("0.00000000").unwrap().is_zero());
    assert!(matches!(
        FixedPoint::parse("-1.5"),
        Err(RecorderError::InvalidDecimal(_))
    ));
    assert!(matches!(
        FixedPoint::parse("1.123456789"),
        Err(RecorderError::InvalidDecimal(_))
    ));
    assert_eq!(kraken_checksum_token("45285.2"), "452852");
    assert_eq!(kraken_checksum_token("0.00100000"), "100000");
    assert_eq!(kraken_checksum_token("0.0000"), "0");
}

#[test]
fn kraken_official_worked_example_post_message_check_and_tamper_failure() {
    let mut reducer = DualVenueReducer::new("BTC-USDT");

    // 1. Official worked example yields CRC32 = 3310070434
    let snap_bytes = kraken_official_worked_example_json();
    let rec1 = mk_record(
        1,
        32,
        1_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &snap_bytes,
    );
    let ev1 = decode_record_payload(rec1.venue, rec1.channel, &rec1.raw_bytes).unwrap();
    reducer.apply_event(&rec1, ev1);

    assert_eq!(reducer.kraken.validity, BookValidity::Valid);
    assert_eq!(reducer.kraken.last_checksum, Some(3310070434));
    assert_eq!(reducer.kraken.book.kraken_top10_crc32(), 3310070434);

    // 2. Apply incremental update mutating BOTH bids and asks with checksum computed AFTER both apply
    let mut shadow = reducer.kraken.book.clone();
    let update_bytes = kraken_book_json_with_valid_crc(
        &mut shadow,
        "update",
        &[("45283.5", "0.25000000")],
        &[("45285.2", "0.00200000")],
    );
    let rec2 = mk_record(
        2,
        500,
        2_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &update_bytes,
    );
    let ev2 = decode_record_payload(rec2.venue, rec2.channel, &rec2.raw_bytes).unwrap();
    reducer.apply_event(&rec2, ev2);
    assert_eq!(reducer.kraken.validity, BookValidity::Valid);

    // 3. Perturb a top-10 level with wrong checksum -> must trigger ChecksumMismatch
    let bad_bytes = br#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":"45283.5","qty":"9.99990000"}],"asks":[],"checksum":123456789}]}"#;
    let rec3 = mk_record(
        3,
        800,
        3_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        bad_bytes,
    );
    let ev3 = decode_record_payload(rec3.venue, rec3.channel, &rec3.raw_bytes).unwrap();
    reducer.apply_event(&rec3, ev3);
    assert!(matches!(
        reducer.kraken.validity,
        BookValidity::Invalid {
            reason: InvalidReason::ChecksumMismatch {
                expected: 123456789,
                ..
            },
            ..
        }
    ));

    // 4. Fresh valid snapshot restores Kraken forward cleanly while preserving Incident history
    let restore_bytes = kraken_official_worked_example_json();
    let rec4 = mk_record(
        4,
        1200,
        4_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &restore_bytes,
    );
    let ev4 = decode_record_payload(rec4.venue, rec4.channel, &rec4.raw_bytes).unwrap();
    reducer.apply_event(&rec4, ev4);
    assert_eq!(reducer.kraken.validity, BookValidity::Valid);
    assert_eq!(reducer.incidents.len(), 1);
    assert_eq!(reducer.incidents[0].detected_ordinal, 3);
    assert_eq!(reducer.incidents[0].restored_ordinal, Some(4));

    // 5. Mutate 11th bid level (below top-10 cutoff 45276.6) with original CRC32 -> still Valid!
    let deep_level_bytes = br#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":"45200.0","qty":"10.00000000"}],"asks":[],"checksum":3310070434}]}"#;
    let rec5 = mk_record(
        5,
        1600,
        5_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        deep_level_bytes,
    );
    let ev5 = decode_record_payload(rec5.venue, rec5.channel, &rec5.raw_bytes).unwrap();
    reducer.apply_event(&rec5, ev5);
    assert_eq!(reducer.kraken.validity, BookValidity::Valid);
}

#[test]
fn binance_buffered_bridge_repeat_gap_and_snapshot_restore() {
    let mut reducer = DualVenueReducer::new("BTC-USDT");

    // Diff [99, 101] arrives BEFORE snapshot 100
    let diff_bridge = br#"{"E":1001,"U":99,"u":101,"b":[["45283.5","1.20000000"]],"a":[["45285.2","0.80000000"]]}"#;
    let r1 = mk_record(
        1,
        32,
        10_000_000,
        Venue::Binance,
        Channel::BinanceDiff,
        diff_bridge,
    );
    let e1 = decode_record_payload(r1.venue, r1.channel, &r1.raw_bytes).unwrap();
    reducer.apply_event(&r1, e1);
    assert!(matches!(
        reducer.binance.validity,
        BookValidity::Invalid {
            reason: InvalidReason::Uninitialized,
            ..
        }
    ));

    // Snapshot lastUpdateId = 100 absorbs buffered [99, 101] -> Valid at 101
    let snap_100 = br#"{"lastUpdateId":100,"bids":[["45282.0","1.00000000"]],"asks":[["45286.0","1.00000000"]]}"#;
    let r2 = mk_record(
        2,
        200,
        20_000_000,
        Venue::Binance,
        Channel::BinanceSnapshot,
        snap_100,
    );
    let e2 = decode_record_payload(r2.venue, r2.channel, &r2.raw_bytes).unwrap();
    reducer.apply_event(&r2, e2);
    assert_eq!(reducer.binance.validity, BookValidity::Valid);
    assert_eq!(reducer.binance.last_update_id, Some(101));

    // Repeat [100, 101] ignored idempotently without corrupting state
    let repeat_101 = br#"{"E":1002,"U":100,"u":101,"b":[["45283.5","999.00000000"]],"a":[]}"#;
    let r3 = mk_record(
        3,
        400,
        30_000_000,
        Venue::Binance,
        Channel::BinanceDiff,
        repeat_101,
    );
    let e3 = decode_record_payload(r3.venue, r3.channel, &r3.raw_bytes).unwrap();
    reducer.apply_event(&r3, e3);
    assert_eq!(reducer.binance.duplicates_ignored, 1);
    assert_eq!(
        reducer.binance.book.top_of_book().bid_qty,
        Some(FixedPoint::parse("1.20000000").unwrap())
    );

    // [103, 103] exposes missing 102 -> SequenceGap
    let gap_103 = br#"{"E":1003,"U":103,"u":103,"b":[["45284.0","1.00000000"]],"a":[]}"#;
    let r4 = mk_record(
        4,
        600,
        40_000_000,
        Venue::Binance,
        Channel::BinanceDiff,
        gap_103,
    );
    let e4 = decode_record_payload(r4.venue, r4.channel, &r4.raw_bytes).unwrap();
    reducer.apply_event(&r4, e4);
    assert!(matches!(
        reducer.binance.validity,
        BookValidity::Invalid {
            reason: InvalidReason::SequenceGap {
                expected_next: 102,
                got_first: 103
            },
            ..
        }
    ));

    // Snapshot 200 alone remains Invalid until bridging diff arrives
    let snap_200 = br#"{"lastUpdateId":200,"bids":[["45284.5","2.00000000"]],"asks":[["45285.5","2.00000000"]]}"#;
    let r5 = mk_record(
        5,
        800,
        50_000_000,
        Venue::Binance,
        Channel::BinanceSnapshot,
        snap_200,
    );
    let e5 = decode_record_payload(r5.venue, r5.channel, &r5.raw_bytes).unwrap();
    reducer.apply_event(&r5, e5);
    assert!(matches!(
        reducer.binance.validity,
        BookValidity::Invalid { .. }
    ));

    // Bridging update [200, 202] restores Binance forward
    let bridge_202 = br#"{"E":1004,"U":200,"u":202,"b":[["45284.6","1.50000000"]],"a":[]}"#;
    let r6 = mk_record(
        6,
        1000,
        60_000_000,
        Venue::Binance,
        Channel::BinanceDiff,
        bridge_202,
    );
    let e6 = decode_record_payload(r6.venue, r6.channel, &r6.raw_bytes).unwrap();
    reducer.apply_event(&r6, e6);
    assert_eq!(reducer.binance.validity, BookValidity::Valid);
    assert_eq!(reducer.binance.last_update_id, Some(202));
    assert_eq!(reducer.incidents.len(), 1);
    assert_eq!(reducer.incidents[0].detected_ordinal, 4);
    assert_eq!(reducer.incidents[0].restored_ordinal, Some(6));
}

#[test]
fn per_venue_isolation_and_stale_apparent_spread_labeled_unusable() {
    let mut reducer = DualVenueReducer::new("BTC-USDT");

    // Seed valid Kraken book at t=0ms with best ask 45285.2
    let k_snap = kraken_official_worked_example_json();
    let r1 = mk_record(
        1,
        32,
        1_000_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &k_snap,
    );
    let e1 = decode_record_payload(r1.venue, r1.channel, &r1.raw_bytes).unwrap();
    reducer.apply_event(&r1, e1);

    // Seed Binance snapshot & bridge at t=0ms
    let b_snap = br#"{"lastUpdateId":10,"bids":[["45283.0","1.0"]],"asks":[["45285.0","1.0"]]}"#;
    let r2 = mk_record(
        2,
        500,
        1_000_000_000,
        Venue::Binance,
        Channel::BinanceSnapshot,
        b_snap,
    );
    let e2 = decode_record_payload(r2.venue, r2.channel, &r2.raw_bytes).unwrap();
    reducer.apply_event(&r2, e2);

    // 2500ms later Binance lifts old ask 45285.0 and rallies bid to 45295.0 (crossing Kraken's stale ask 45285.2 by +9.8!)
    let b_diff = br#"{"E":3500,"U":11,"u":11,"b":[["45295.0","0.5"]],"a":[["45285.0","0"],["45296.0","0.5"]]}"#;
    let r3 = mk_record(
        3,
        700,
        3_500_000_000,
        Venue::Binance,
        Channel::BinanceDiff,
        b_diff,
    );
    let e3 = decode_record_payload(r3.venue, r3.channel, &r3.raw_bytes).unwrap();
    reducer.apply_event(&r3, e3);

    // At threshold 500ms: Binance is fresh/valid, Kraken is Valid individually (2500ms old -> stale for cross-venue check)
    let report = evaluate_as_of(&reducer, "receipt_ns=3500ms", 3_500_000_000, 500);
    assert!(report.binance.usable);
    assert!(!report.kraken.usable);
    assert!(report.kraken.stale);
    assert_eq!(report.kraken.age_ms, Some(2500));
    assert!(report.apparent_cross_venue_edge.is_some());
    assert!(report.usable_cross_venue_edge.is_none());
    assert!(matches!(
        report.spread_status,
        SpreadStatus::Unusable { .. }
    ));
    assert!(!PASSIVE_QUEUE_NON_CLAIM.is_empty());
    assert!(!CLOCK_SAMPLING_POLICY.is_empty());
}

#[test]
fn tape_restart_torn_tail_corrupt_interior_and_checkpoint_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("test.tape");
    let manifest = dir.path().join("manifest.json");
    let ckpt_path = dir.path().join("ckpt.json");

    // Session 1: write 2 valid records (with identical receipt_ns -> distinguished by ordinal!)
    let mut w1 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    let s1 = w1.session_id();
    let rec1 = w1
        .append(
            Venue::Binance,
            Channel::BinanceSnapshot,
            "BTC-USDT",
            1_700_000_000_000_000_000,
            None,
            br#"{"lastUpdateId":100,"bids":[["45283.5","1.0"]],"asks":[["45285.2","1.0"]]}"#,
        )
        .unwrap();
    let rec2 = w1
        .append(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            1_700_000_000_000_000_000, // exact same wall clock as rec1
            None,
            &kraken_official_worked_example_json(),
        )
        .unwrap();
    w1.flush().unwrap();
    drop(w1);

    assert_eq!(rec1.capture_ordinal, 1);
    assert_eq!(rec2.capture_ordinal, 2);

    // Save v1 checkpoint after session 1
    let (pre_out, _, _) =
        replay_tape(&tape, "BTC-USDT", None, Some(&ckpt_path), None, 1000).unwrap();
    assert_eq!(pre_out.records_replayed, 2);

    // Simulate torn final record at EOF (valid 4-byte body_len=0x48=72 followed by partial body)
    {
        let mut f = OpenOptions::new().append(true).open(&tape).unwrap();
        f.write_all(&[0x48, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33])
            .unwrap();
        f.sync_all().unwrap();
    }

    let summary_torn = read_tape_from_offset(&tape, 0).unwrap();
    assert_eq!(summary_torn.records.len(), 2);
    assert_eq!(summary_torn.torn_tail_bytes, 7);

    // Session 2 reopens tape -> truncates torn bytes cleanly, increments session_id, appends ordinal 3
    let mut w2 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    let s2 = w2.session_id();
    assert!(s2 > s1);
    assert_eq!(w2.recovered_torn_bytes(), 7);
    let rec3 = w2
        .append(
            Venue::Binance,
            Channel::BinanceDiff,
            "BTC-USDT",
            1_700_000_000_100_000_000,
            None,
            br#"{"E":100,"U":101,"u":101,"b":[["45283.6","2.0"]],"a":[]}"#,
        )
        .unwrap();
    assert_eq!(rec3.capture_ordinal, 3);
    assert_eq!(rec3.session_id, s2);
    w2.flush().unwrap();
    drop(w2);

    // Full replay vs checkpoint-resumed replay must yield identical canonical hash
    let (full_out, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 1000).unwrap();
    let (ckpt_out, _, _) =
        replay_tape(&tape, "BTC-USDT", Some(&ckpt_path), None, None, 1000).unwrap();
    assert_eq!(full_out.records_replayed, 3);
    assert_eq!(ckpt_out.records_replayed, 1);
    assert_eq!(full_out.canonical_hash, ckpt_out.canonical_hash);

    // Checkpoint version mismatch check
    let mut bad_ckpt = ReplayCheckpoint::load_checked(&ckpt_path).unwrap();
    bad_ckpt.checkpoint_version = 99;
    let bad_ckpt_path = dir.path().join("ckpt_v99.json");
    bad_ckpt.save_atomic(&bad_ckpt_path).unwrap();
    assert!(matches!(
        ReplayCheckpoint::load_checked(&bad_ckpt_path),
        Err(RecorderError::CheckpointVersionMismatch {
            expected: 1,
            found: 99
        })
    ));

    // Bad magic header fails loudly
    let bad_magic = dir.path().join("bad_magic.tape");
    std::fs::write(&bad_magic, b"NOT_MDRTAPE1_HEADER_00000000000000").unwrap();
    assert_ne!(&std::fs::read(&bad_magic).unwrap()[..8], TAPE_MAGIC);
    assert!(matches!(
        read_tape_from_offset(&bad_magic, 0),
        Err(RecorderError::InvalidTapeMagic)
    ));

    // Historical as-of query at ordinal 1 vs full replay ordinal 3 shows monotonic ordering
    let (_asof_out, asof_1, _) = replay_tape(
        &tape,
        "BTC-USDT",
        None,
        None,
        Some(AsOfTarget::Ordinal(1)),
        1000,
    )
    .unwrap();
    assert_eq!(asof_1.target_ordinal_reached, 1);
    assert!(asof_1.binance.usable);
    assert!(!asof_1.kraken.usable);

    // Corrupt interior record byte -> must fail explicitly with CorruptInteriorRecord
    let mut bytes = std::fs::read(&tape).unwrap();
    bytes[72] ^= 0x55;
    std::fs::write(&tape, bytes).unwrap();
    assert!(matches!(
        read_tape_from_offset(&tape, 0),
        Err(RecorderError::CorruptInteriorRecord { .. })
    ));
}

#[test]
fn seeded_oracle_equivalence_and_zero_qty_delete_and_determinism() {
    let mut reducer = DualVenueReducer::new("BTC-USDT");
    let mut replay_again = DualVenueReducer::new("BTC-USDT");
    let mut oracle = SlowReferenceOracle::default();

    // Seed initial valid snapshots
    let b_snap = br#"{"lastUpdateId":1000,"bids":[["45283.5","1.00000000"],["45282.0","2.00000000"]],"asks":[["45285.2","1.00000000"],["45286.0","2.00000000"]]}"#;
    let r0 = mk_record(
        1,
        32,
        1_000_000,
        Venue::Binance,
        Channel::BinanceSnapshot,
        b_snap,
    );
    let k_snap = kraken_official_worked_example_json();
    let r1 = mk_record(
        2,
        200,
        2_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &k_snap,
    );

    for r in [&r0, &r1] {
        let e_prod = decode_record_payload(r.venue, r.channel, &r.raw_bytes).unwrap();
        let e_re = decode_record_payload(r.venue, r.channel, &r.raw_bytes).unwrap();
        let e_ora = decode_record_payload(r.venue, r.channel, &r.raw_bytes).unwrap();
        reducer.apply_event(r, e_prod);
        replay_again.apply_event(r, e_re);
        oracle.apply(e_ora);
    }
    let mut kraken_oracle_book = reducer.kraken.book.clone();

    // 60 seeded deterministic legal updates including zero-qty deletions and level replacements
    let mut seed: u64 = 0x5eed_cafe_1234_5678;
    let mut b_uid = 1001u64;
    let mut offset = 600u64;

    for (step, ordinal) in (0..60).zip(3u64..) {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let ts = ordinal * 1_000_000;

        let rec = if step % 2 == 0 {
            let bp = format!("4528{}.{}", 1 + (seed % 3), (seed >> 8) % 9);
            let ap = format!("4528{}.{}", 5 + (seed % 3), (seed >> 12) % 9);
            // Every 5th Binance diff explicitly sets qty=0 to test level deletion
            let bq = if step % 10 == 0 {
                "0.00000000".to_string()
            } else {
                format!("0.{:08}", 10_000_000 + ((seed >> 16) % 9_000_000))
            };
            let aq = format!("0.{:08}", 10_000_000 + ((seed >> 24) % 9_000_000));
            let uid = b_uid;
            b_uid += 1;
            let raw = format!(
                r#"{{"E":{ts},"U":{uid},"u":{uid},"b":[["{bp}","{bq}"]],"a":[["{ap}","{aq}"]]}}"#
            )
            .into_bytes();
            mk_record(
                ordinal,
                offset,
                ts,
                Venue::Binance,
                Channel::BinanceDiff,
                &raw,
            )
        } else {
            let bq = if step % 9 == 0 {
                "0.00000000".to_string()
            } else {
                format!("0.{:08}", 5_000_000 + ((seed >> 20) % 5_000_000))
            };
            let aq = format!("0.{:08}", 5_000_000 + ((seed >> 28) % 5_000_000));
            let raw = kraken_book_json_with_valid_crc(
                &mut kraken_oracle_book,
                "update",
                &[("45282.1", &bq)],
                &[("45289.6", &aq)],
            );
            mk_record(
                ordinal,
                offset,
                ts,
                Venue::Kraken,
                Channel::KrakenBook,
                &raw,
            )
        };

        offset = rec.next_offset;

        let ep = decode_record_payload(rec.venue, rec.channel, &rec.raw_bytes).unwrap();
        let er = decode_record_payload(rec.venue, rec.channel, &rec.raw_bytes).unwrap();
        let eo = decode_record_payload(rec.venue, rec.channel, &rec.raw_bytes).unwrap();
        reducer.apply_event(&rec, ep);
        replay_again.apply_event(&rec, er);
        oracle.apply(eo);

        let (pb_bids, pb_asks) = reducer.binance.book.to_vec_pair();
        let (pk_bids, pk_asks) = reducer.kraken.book.to_vec_pair();
        assert!(levels_match(&pb_bids, &oracle.binance.bids));
        assert!(levels_match(&pb_asks, &oracle.binance.asks));
        assert!(levels_match(&pk_bids, &oracle.kraken.bids));
        assert!(levels_match(&pk_asks, &oracle.kraken.asks));
        assert_eq!(
            reducer.canonical_books_digest(),
            oracle.canonical_books_digest()
        );
        assert_eq!(reducer.canonical_hash(), replay_again.canonical_hash());
    }

    // Explicit check that zero-qty deletes removed keys instead of leaving 0-qty zombies
    assert!(reducer.binance.book.bids.values().all(|l| !l.qty.is_zero()));
    assert!(reducer.kraken.book.bids.values().all(|l| !l.qty.is_zero()));
}

#[tokio::test]
async fn bounded_tokio_queue_drained_vs_overflow_loss_recorded() {
    let dir = tempfile::tempdir().unwrap();

    let frames: Vec<InboundFrame> = (0..25u64)
        .map(|i| {
            InboundFrame::with_receipt_ns(
                Venue::Binance,
                Channel::BinanceDiff,
                "BTC-USDT",
                1_700_000_000_000_000_000 + i * 1_000_000,
                None,
                format!(
                    r#"{{"E":1000,"U":{},"u":{},"b":[["45283.5","1.0"]],"a":[]}}"#,
                    100 + i,
                    100 + i
                )
                .into_bytes(),
            )
        })
        .collect();

    // Case 1: Drained (capacity >= burst, no artificial slowness)
    let drained_tape = dir.path().join("drained.tape");
    let drained_manifest = dir.path().join("drained.json");
    let drained_stats =
        run_bounded_burst(&drained_tape, &drained_manifest, 32, frames.clone(), None)
            .await
            .unwrap();
    assert_eq!(drained_stats.dropped_frames, 0);
    assert_eq!(drained_stats.persisted_loss_markers, 0);
    assert_eq!(drained_stats.persisted_frames, 25);

    // Case 2: Slow consumer + tiny bounded capacity (2) -> Lost explicitly surfaced on tape & in replay
    let lost_tape = dir.path().join("lost.tape");
    let lost_manifest = dir.path().join("lost.json");
    let lost_stats = run_bounded_burst(
        &lost_tape,
        &lost_manifest,
        2,
        frames,
        Some(Duration::from_millis(6)),
    )
    .await
    .unwrap();
    assert!(lost_stats.dropped_frames > 0);
    assert!(lost_stats.persisted_loss_markers >= 1);

    let summary = read_tape_from_offset(&lost_tape, 0).unwrap();
    assert!(
        summary
            .records
            .iter()
            .any(|r| r.channel == Channel::IngestionLoss)
    );

    let (replay_out, _, _) = replay_tape(&lost_tape, "BTC-USDT", None, None, None, 1000).unwrap();
    assert!(replay_out.incidents.iter().any(|inc| {
        matches!(inc.reason, InvalidReason::IngestionOverflow { dropped_count, .. } if dropped_count > 0)
    }));
}

#[test]
fn workstation_export_generates_verified_companion_digest() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("exp.tape");
    let manifest = dir.path().join("exp.manifest.json");
    let export_out = dir.path().join("export");

    let mut w = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    w.append(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        1_730_000_000_000_000_000,
        None,
        br#"{"lastUpdateId":50,"bids":[["45283.5","1.0"]],"asks":[["45285.2","1.0"]]}"#,
    )
    .unwrap();
    w.append(
        Venue::Kraken,
        Channel::KrakenBook,
        "BTC-USDT",
        1_730_000_000_005_000_000,
        None,
        &kraken_official_worked_example_json(),
    )
    .unwrap();
    w.flush().unwrap();
    drop(w);

    let summary =
        export_for_workstation(&tape, &export_out, "mdr-test-v1", "BTC-USDT", 1000).unwrap();
    assert_eq!(summary.quote_count, 2);
    assert_eq!(summary.l2_snapshot_count, 2);

    // Recompute Project A digest independently to prove exact compatibility
    let mut h = Sha256::new();
    for name in [
        "orders.jsonl",
        "fills.jsonl",
        "quotes.jsonl",
        "market_trades.jsonl",
        "l2_snapshots.jsonl",
    ] {
        let raw = std::fs::read_to_string(export_out.join(name)).unwrap();
        let norm = raw.replace("\r\n", "\n");
        h.update(format!("FILE:{name}\n").as_bytes());
        h.update(norm.as_bytes());
        if !norm.ends_with('\n') {
            h.update(b"\n");
        }
    }
    let expected = format!("{:x}", h.finalize());
    assert_eq!(summary.sha256_digest, expected);
}

#[test]
fn fast_tail_seek_lz4_v2_compression_and_segment_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("v2.tape");
    let manifest = dir.path().join("v2.manifest.json");

    let mut w1 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    assert_eq!(w1.format_version(), TAPE_FORMAT_VERSION);
    assert!(!w1.used_fast_tail_recovery());
    for i in 0..5u64 {
        w1.append(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            1_730_000_000_000_000_000 + i * 1_000_000,
            None,
            &kraken_official_worked_example_json(),
        )
        .unwrap();
    }
    w1.flush().unwrap();
    drop(w1);

    // Streaming O(1) reader verifies compression actually shrank payloads
    let mut stream = TapeStream::open(&tape, 0).unwrap();
    let mut count = 0u64;
    for item in &mut stream {
        let _ = item.unwrap();
        count += 1;
    }
    let stats = stream.finish_stats();
    assert_eq!(count, 5);
    assert!(stats.compressed_records >= 5);
    assert!(stats.raw_payload_bytes > stats.stored_payload_bytes * 2);

    // Reopen on clean or torn tail -> triggers O(1) tail seek instead of scanning offset 0
    let w2 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    assert!(w2.used_fast_tail_recovery());
    drop(w2);

    // Rolling segmented writer rolls when max_segment_bytes is exceeded
    let seg_dir = dir.path().join("segments");
    let mut seg = SegmentedTapeWriter::open_or_create(&seg_dir, 1024, true).unwrap();
    let payload = kraken_official_worked_example_json();
    for i in 0..10u64 {
        seg.append(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            1_730_000_000_000_000_000 + i * 1_000_000,
            None,
            &payload,
        )
        .unwrap();
    }
    seg.flush().unwrap();
    assert!(seg.segment_paths().len() >= 2);
}

#[tokio::test]
async fn per_venue_bounded_queue_overflow_isolates_healthy_peer() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("isolated.tape");
    let manifest = dir.path().join("isolated.manifest.json");

    let mut frames = Vec::new();
    for i in 0..24u64 {
        frames.push(InboundFrame::with_receipt_ns(
            Venue::Binance,
            Channel::BinanceDiff,
            "BTC-USDT",
            1_730_000_000_000_000_000 + i * 1_000_000,
            None,
            format!(
                r#"{{"E":1000,"U":{},"u":{},"b":[["45283.5","1.0"]],"a":[]}}"#,
                100 + i,
                100 + i
            )
            .into_bytes(),
        ));
    }
    frames.push(InboundFrame::with_receipt_ns(
        Venue::Kraken,
        Channel::KrakenBook,
        "BTC-USDT",
        1_730_000_000_030_000_000,
        None,
        kraken_official_worked_example_json(),
    ));

    // Only Binance has slow consumer delay; Kraken drains effortlessly without drops
    let stats = run_bounded_burst_with_delays(
        &tape,
        &manifest,
        2,
        frames,
        Some(Duration::from_millis(8)),
        None,
    )
    .await
    .unwrap();

    assert!(stats.binance_dropped_frames > 0);
    assert_eq!(stats.kraken_dropped_frames, 0);

    let (outcome, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 1000).unwrap();
    assert!(matches!(
        outcome.binance.validity,
        BookValidity::Invalid {
            reason: InvalidReason::IngestionOverflow { .. },
            ..
        }
    ));
    assert_eq!(outcome.kraken.validity, BookValidity::Valid);
}

#[test]
fn checkpoint_awaiting_bridge_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("bridge_ckpt.tape");
    let manifest = dir.path().join("bridge_ckpt.manifest.json");
    let ckpt = dir.path().join("bridge.ckpt.json");

    let mut w1 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    w1.append(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        1_730_000_000_000_000_000,
        None,
        br#"{"lastUpdateId":100,"bids":[["45283.5","1.0"]],"asks":[["45285.2","1.0"]]}"#,
    )
    .unwrap();
    w1.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        1_730_000_000_010_000_000,
        None,
        br#"{"E":1000,"U":105,"u":105,"b":[["45283.6","1.0"]],"a":[]}"#,
    )
    .unwrap();
    w1.append(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        1_730_000_000_020_000_000,
        None,
        br#"{"lastUpdateId":200,"bids":[["45284.0","1.0"]],"asks":[["45285.5","1.0"]]}"#,
    )
    .unwrap();
    w1.flush().unwrap();
    drop(w1);

    // Checkpoint taken right after recovery snapshot 200 BEFORE bridging diff [200, 202] arrives
    let (pre, _, _) = replay_tape(&tape, "BTC-USDT", None, Some(&ckpt), None, 1000).unwrap();
    assert!(matches!(pre.binance.validity, BookValidity::Invalid { .. }));

    let mut w2 = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    w2.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        1_730_000_000_030_000_000,
        None,
        br#"{"E":1000,"U":200,"u":202,"b":[["45284.1","1.5"]],"a":[]}"#,
    )
    .unwrap();
    w2.flush().unwrap();
    drop(w2);

    let (full, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 1000).unwrap();
    let (resumed, _, _) = replay_tape(&tape, "BTC-USDT", Some(&ckpt), None, None, 1000).unwrap();
    assert_eq!(resumed.binance.validity, BookValidity::Valid);
    assert_eq!(resumed.canonical_hash, full.canonical_hash);
}

#[tokio::test]
async fn live_ws_rest_connector_end_to_end_local_mock() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("live_mock.tape");
    let manifest = dir.path().join("live_mock.manifest.json");
    let export_dir = dir.path().join("live_export");

    // 1. Mock Binance HTTP REST /api/v3/depth
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = http_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let body =
                r#"{"lastUpdateId":100,"bids":[["45282.0","1.0"]],"asks":[["45286.0","1.0"]]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    // 2. Mock Binance WebSocket server sending diff [99, 101] + public trade
    let b_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_ws_addr = b_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = b_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            let diff = r#"{"e":"depthUpdate","E":1731000000010,"U":99,"u":101,"b":[["45283.5","1.2"]],"a":[["45285.2","0.8"]]}"#;
            let _ = ws.send(Message::Text(diff.into())).await;
            let trade = r#"{"e":"trade","E":1731000000020,"T":1731000000020,"t":777,"p":"45285.2","q":"0.10","m":false}"#;
            let _ = ws.send(Message::Text(trade.into())).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    // 3. Mock Kraken WebSocket v2 server sending official snapshot + trade
    let k_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k_ws_addr = k_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = k_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            // Drain initial subscribe messages
            let _ = tokio::time::timeout(Duration::from_millis(100), ws.next()).await;
            let snap = String::from_utf8(kraken_official_worked_example_json()).unwrap();
            let _ = ws.send(Message::Text(snap.into())).await;
            let k_trade = r#"{"channel":"trade","type":"update","data":[{"price":"45285.2","qty":"0.05","side":"buy","trade_id":991}]}"#;
            let _ = ws.send(Message::Text(k_trade.into())).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    let mut cfg = LiveCaptureConfig::public_btc(tape.clone(), manifest, 1);
    cfg.duration = Duration::from_millis(350);
    cfg.binance_ws_url = Some(format!("ws://{b_ws_addr}"));
    cfg.pairs[0].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.pairs[0].kraken_pair = "BTC/USD".into();
    cfg.kraken_ws_url = format!("ws://{k_ws_addr}");

    let report = run_live_capture(cfg).await.unwrap();
    assert!(report.binance_snapshots >= 1);
    assert!(report.binance_messages >= 1);
    assert!(report.kraken_messages >= 1);

    let (outcome, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 2000).unwrap();
    assert_eq!(outcome.binance.validity, BookValidity::Valid);
    assert_eq!(outcome.kraken.validity, BookValidity::Valid);

    let exported =
        export_for_workstation(&tape, &export_dir, "live-mock-v1", "BTC-USDT", 2000).unwrap();
    assert!(exported.trade_count >= 2);
}

#[test]
fn crossed_single_venue_book_rejected_and_isolated() {
    let mut reducer = DualVenueReducer::new("BTC-USDT");
    let k_snap = kraken_official_worked_example_json();
    let r1 = mk_record(
        1,
        32,
        1_000_000,
        Venue::Kraken,
        Channel::KrakenBook,
        &k_snap,
    );
    let e1 = decode_record_payload(r1.venue, r1.channel, &r1.raw_bytes).unwrap();
    reducer.apply_event(&r1, e1);

    // Crossed Binance snapshot: bid 45300.0 >= ask 45285.0
    let b_crossed = br#"{"lastUpdateId":10,"bids":[["45300.0","1.0"]],"asks":[["45285.0","1.0"]]}"#;
    let r2 = mk_record(
        2,
        500,
        2_000_000,
        Venue::Binance,
        Channel::BinanceSnapshot,
        b_crossed,
    );
    let e2 = decode_record_payload(r2.venue, r2.channel, &r2.raw_bytes).unwrap();
    reducer.apply_event(&r2, e2);

    assert!(matches!(
        reducer.binance.validity,
        BookValidity::Invalid {
            reason: InvalidReason::CrossedBook { .. },
            ..
        }
    ));
    assert_eq!(reducer.kraken.validity, BookValidity::Valid);
    assert_eq!(reducer.incidents.len(), 1);
}

#[test]
fn unified_multi_segment_streaming_replay_and_sparse_index() {
    let dir = tempfile::tempdir().unwrap();
    let seg_dir = dir.path().join("rolled");
    let mut sink = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024)).unwrap();

    let k_snap = kraken_official_worked_example_json();
    for i in 0..16u64 {
        sink.append_fast(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            1_731_000_000_000_000_000 + i * 1_000_000,
            None,
            &k_snap,
        )
        .unwrap();
    }
    sink.flush().unwrap();
    drop(sink);

    let first_seg = seg_dir.join("segment_000001.tape");
    let idx_entries = read_sparse_index(&first_seg).unwrap();
    assert!(!idx_entries.is_empty());
    assert_eq!(idx_entries[0].capture_ordinal, 1);

    // Unified streaming replay transparently iterates all rolling segments inside seg_dir
    let (outcome, _, _) = replay_tape(&seg_dir, "BTC-USDT", None, None, None, 2000).unwrap();
    assert_eq!(outcome.records_replayed, 16);
    assert_eq!(outcome.kraken.validity, BookValidity::Valid);
}

#[test]
fn batched_kraken_trades_and_rfc3339_timestamps() {
    let parsed_ns = parse_rfc3339_ns("2026-12-01T03:54:16.123456Z").unwrap();
    assert_eq!(parsed_ns % 1_000_000_000, 123_456_000);
    assert!(parsed_ns > 1_796_000_000_000_000_000);

    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("batch_trades.tape");
    let manifest = dir.path().join("batch_trades.manifest.json");
    let export_out = dir.path().join("export");

    let mut w = TapeWriter::open_or_create(&tape, &manifest).unwrap();
    // Single Kraken frame containing 2 batched trades with ISO RFC3339 strings
    let batch_payload = br#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","price":"58281.7","qty":"0.01","side":"buy","trade_id":101,"timestamp":"2026-12-01T03:54:16.100Z"},{"symbol":"BTC/USD","price":"58281.6","qty":"0.02","side":"sell","trade_id":102,"timestamp":"2026-12-01T03:54:16.250Z"}]}"#;
    w.append_fast(
        Venue::Kraken,
        Channel::KrakenTrade,
        "BTC-USDT",
        1_796_097_256_300_000_000,
        parse_rfc3339_ns("2026-12-01T03:54:16.100Z"),
        batch_payload,
    )
    .unwrap();
    w.flush().unwrap();
    drop(w);

    let summary =
        export_for_workstation(&tape, &export_out, "batch-trd-v1", "BTC-USDT", 1000).unwrap();
    assert_eq!(summary.trade_count, 2);

    let jsonl = std::fs::read_to_string(export_out.join("market_trades.jsonl")).unwrap();
    let lines: Vec<&str> = jsonl.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("KR-TRD-101"));
    assert!(lines[1].contains("KR-TRD-102"));
    assert_ne!(
        serde_json::from_str::<serde_json::Value>(lines[0]).unwrap()["eventTimeMs"],
        serde_json::from_str::<serde_json::Value>(lines[1]).unwrap()["eventTimeMs"]
    );
}

#[tokio::test]
async fn live_watchdog_auto_resnapshot_on_gap_idle_timeout_and_multi_pair() {
    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("live_watchdog.tape");
    let manifest = dir.path().join("live_watchdog.manifest.json");

    let snap_requests = Arc::new(AtomicUsize::new(0));
    let snap_req_clone = Arc::clone(&snap_requests);
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = http_listener.accept().await {
            let count = snap_req_clone.fetch_add(1, Ordering::SeqCst) + 1;
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            // 1st REST snapshot returns lastUpdateId=100; 2nd triggered by gap returns 200
            let body = if count == 1 {
                r#"{"lastUpdateId":100,"bids":[["45282.0","1.0"]],"asks":[["45286.0","1.0"]]}"#
            } else {
                r#"{"lastUpdateId":200,"bids":[["45290.0","1.0"]],"asks":[["45292.0","1.0"]]}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    // Binance WS server: conn 1 sends bridge [99,101], gap [105,105] to trigger resnapshot, then idles to test timeout!
    // Conn 2 sends post-resnapshot bridge [200,202] + second pair ETHUSDT diff!
    let b_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_ws_addr = b_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        for conn_num in 1..=2usize {
            if let Ok((stream, _)) = b_ws_listener.accept().await
                && let Ok(mut ws) = accept_async(stream).await
            {
                if conn_num == 1 {
                    let bridge = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1731000000010,"U":99,"u":101,"b":[["45283.5","1.2"]],"a":[["45285.2","0.8"]]}}"#;
                    let _ = ws.send(Message::Text(bridge.into())).await;
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    let gap = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1731000000120,"U":105,"u":105,"b":[["45284.0","1.0"]],"a":[]}}"#;
                    let _ = ws.send(Message::Text(gap.into())).await;
                    // Go silent longer than 140ms idle_read_timeout so live client triggers timeout reconnect
                    tokio::time::sleep(Duration::from_millis(280)).await;
                } else {
                    let heal = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1731000000500,"U":200,"u":202,"b":[["45291.0","1.5"]],"a":[["45292.0","1.0"]]}}"#;
                    let _ = ws.send(Message::Text(heal.into())).await;
                    let eth = r#"{"stream":"ethusdt@trade","data":{"e":"trade","s":"ETHUSDT","E":1731000000510,"T":1731000000510,"t":55,"p":"2850.5","q":"1.2","m":false}}"#;
                    let _ = ws.send(Message::Text(eth.into())).await;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    });

    let k_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k_ws_addr = k_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = k_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            let _ = tokio::time::timeout(Duration::from_millis(80), ws.next()).await;
            let snap = String::from_utf8(kraken_official_worked_example_json()).unwrap();
            let _ = ws.send(Message::Text(snap.into())).await;
            tokio::time::sleep(Duration::from_millis(900)).await;
        }
    });

    let mut cfg = LiveCaptureConfig::public_pairs(
        tape.clone(),
        manifest,
        None,
        vec!["BTC-USDT=btcusdt:BTC/USD".into(), "ETH-USDT".into()],
        1,
    )
    .unwrap();
    cfg.duration = Duration::from_millis(850);
    cfg.idle_read_timeout = Duration::from_millis(140);
    cfg.binance_ws_url = Some(format!("ws://{b_ws_addr}"));
    cfg.pairs[0].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.pairs[1].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.kraken_ws_url = format!("ws://{k_ws_addr}");

    let report = run_live_capture(cfg).await.unwrap();
    assert!(report.binance_resnapshots_triggered >= 1);
    assert!(report.binance_idle_timeouts >= 1);
    assert!(snap_requests.load(Ordering::SeqCst) >= 2);

    // Replay BTC-USDT only -> sees gap incident AND self-healed restoration, plus non-empty venue_time_ns!
    let (btc_outcome, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 5000).unwrap();
    assert_eq!(btc_outcome.binance.validity, BookValidity::Valid);
    assert!(!btc_outcome.incidents.is_empty());
    assert!(btc_outcome.incidents[0].restored_ordinal.is_some());

    // Verify ETH-USDT routed cleanly into same tape without colliding with BTC-USDT
    let eth_export = dir.path().join("eth_export");
    let eth_summary =
        export_for_workstation(&tape, &eth_export, "eth-multi-v1", "ETH-USDT", 5000).unwrap();
    assert!(eth_summary.trade_count >= 1);
}

#[test]
fn segmented_session_id_stability_multi_segment_checkpoint_and_sparse_scan() {
    let dir = tempfile::tempdir().unwrap();
    let seg_dir = dir.path().join("rolled_ckpt");
    let ckpt_path = dir.path().join("seg_ckpt.json");

    let k_snap = kraken_official_worked_example_json();
    let mut sink = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024)).unwrap();
    for i in 0..16u64 {
        sink.append_fast(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            1_731_000_000_000_000_000 + i * 1_000_000,
            None,
            &k_snap,
        )
        .unwrap();
    }
    sink.flush().unwrap();
    drop(sink);

    // Every record across ALL segments in one run must share session_id == 1
    let window_all = scan_raw_from_index(&seg_dir, AsOfTarget::Ordinal(1), 100).unwrap();
    assert_eq!(window_all.records_returned, 16);
    assert!(window_all.records.iter().all(|r| r.session_id == 1));

    // Binary search via .idx jumps directly into a later segment
    let window_tail = scan_raw_from_index(&seg_dir, AsOfTarget::Ordinal(12), 4).unwrap();
    assert_eq!(window_tail.records_returned, 4);
    assert_eq!(window_tail.first_matching_ordinal, Some(12));
    assert!(window_tail.index_hit_segment.is_some());

    // Save checkpoint past segment 1 (must record exact segment_name)
    let (_pre_out, _, _) =
        replay_tape(&seg_dir, "BTC-USDT", None, Some(&ckpt_path), None, 2000).unwrap();
    let saved_ckpt = ReplayCheckpoint::load_checked(&ckpt_path).unwrap();
    assert!(saved_ckpt.segment_name.is_some());
    assert_ne!(
        saved_ckpt.segment_name.as_deref(),
        Some("segment_000001.tape")
    );

    // Append session 2 records across another segment boundary
    let mut sink2 = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024)).unwrap();
    for i in 16..20u64 {
        sink2
            .append_fast(
                Venue::Kraken,
                Channel::KrakenBook,
                "BTC-USDT",
                1_731_000_000_000_000_000 + i * 1_000_000,
                None,
                &k_snap,
            )
            .unwrap();
    }
    sink2.flush().unwrap();
    drop(sink2);

    // Multi-segment checkpoint resume must replay ONLY the 4 post-checkpoint records & match hash!
    let (full_out, _, _) = replay_tape(&seg_dir, "BTC-USDT", None, None, None, 2000).unwrap();
    let (resumed_out, _, _) =
        replay_tape(&seg_dir, "BTC-USDT", Some(&ckpt_path), None, None, 2000).unwrap();
    assert_eq!(full_out.records_replayed, 20);
    assert_eq!(resumed_out.records_replayed, 4);
    assert_eq!(full_out.canonical_hash, resumed_out.canonical_hash);
}

#[tokio::test]
async fn live_watchdog_heals_initial_snapshot_failure_and_preserves_quote_currency() {
    // Verify BTC-USDT never conflates Kraken BTC/USD unless overridden explicitly
    let pair = LivePair::parse_spec("BTC-USDT").unwrap();
    assert_eq!(pair.binance_symbol, "btcusdt");
    assert_eq!(pair.kraken_pair, "BTC/USDT");
    let custom = LivePair::parse_spec("BTC-USDT=btcusdt:BTC/USD").unwrap();
    assert_eq!(custom.kraken_pair, "BTC/USD");

    let dir = tempfile::tempdir().unwrap();
    let tape = dir.path().join("init_heal.tape");
    let manifest = dir.path().join("init_heal.manifest.json");

    // Mock HTTP REST for Binance
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = http_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let body =
                r#"{"lastUpdateId":100,"bids":[["45282.0","1.0"]],"asks":[["45286.0","1.0"]]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let b_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_ws_addr = b_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = b_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            let bridge = r#"{"e":"depthUpdate","s":"BTCUSDT","E":1731000000010,"U":99,"u":101,"b":[["45283.5","1.2"]],"a":[["45285.2","0.8"]]}"#;
            let _ = ws.send(Message::Text(bridge.into())).await;
            tokio::time::sleep(Duration::from_millis(600)).await;
        }
    });

    // Mock Kraken WS: VERY FIRST snapshot has bogus CRC32 -> must STILL trigger resubscribe & heal!
    let k_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k_ws_addr = k_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = k_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            // Drain initial subscribe
            let _ = tokio::time::timeout(Duration::from_millis(100), ws.next()).await;
            let _ = tokio::time::timeout(Duration::from_millis(100), ws.next()).await;
            // Send corrupted initial snapshot (`checksum: 111`) -> was_valid was false!
            let bad_snap = r#"{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":"45283.5","qty":"1.0"}],"asks":[{"price":"45285.2","qty":"1.0"}],"checksum":111}]}"#;
            let _ = ws.send(Message::Text(bad_snap.into())).await;

            // Expect unsubscribe + subscribe recovery sent by watchdog even when initial snapshot failed!
            while let Ok(Some(Ok(Message::Text(txt)))) =
                tokio::time::timeout(Duration::from_millis(500), ws.next()).await
            {
                if txt.contains("\"method\":\"subscribe\"") && txt.contains("\"channel\":\"book\"")
                {
                    let good_snap =
                        String::from_utf8(kraken_official_worked_example_json()).unwrap();
                    let _ = ws.send(Message::Text(good_snap.into())).await;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    });

    let mut cfg = LiveCaptureConfig::public_btc(tape.clone(), manifest, 1);
    cfg.duration = Duration::from_millis(550);
    cfg.resync_cooldown = Duration::from_millis(50);
    cfg.binance_ws_url = Some(format!("ws://{b_ws_addr}"));
    cfg.pairs[0].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.pairs[0].kraken_pair = "BTC/USD".into();
    cfg.kraken_ws_url = format!("ws://{k_ws_addr}");

    let report = run_live_capture(cfg).await.unwrap();
    assert!(report.kraken_resubscribes_triggered >= 1);

    let (outcome, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 5000).unwrap();
    assert_eq!(outcome.kraken.validity, BookValidity::Valid);
    assert!(outcome.incidents.iter().any(|inc| {
        inc.venue == Venue::Kraken
            && matches!(inc.reason, InvalidReason::ChecksumMismatch { .. })
            && inc.restored_ordinal.is_some()
    }));
}

#[test]
fn v3_long_instrument_and_v2_backward_compat_zero_alloc_replay() {
    let dir = tempfile::tempdir().unwrap();
    let long_inst = "1000SHIB-PERPETUAL-2026";
    assert!(long_inst.len() > 16);

    // Default v3 cleanly handles >16-byte instrument names and LZ4 compression
    let v3_tape = dir.path().join("v3_long.tape");
    let v3_manifest = dir.path().join("v3_long.manifest.json");
    let mut w3 = TapeWriter::open_or_create(&v3_tape, &v3_manifest).unwrap();
    assert_eq!(w3.format_version(), TAPE_FORMAT_VERSION);
    w3.append_fast(
        Venue::Binance,
        Channel::BinanceSnapshot,
        long_inst,
        1_731_000_000_000_000_000,
        None,
        br#"{"lastUpdateId":10,"bids":[["0.000025","100.0"]],"asks":[["0.000026","100.0"]]}"#,
    )
    .unwrap();
    w3.flush().unwrap();
    drop(w3);

    let (v3_out, _, _) = replay_tape(&v3_tape, long_inst, None, None, None, 5000).unwrap();
    assert_eq!(v3_out.records_replayed, 1);
    assert_eq!(v3_out.binance.validity, BookValidity::Valid);

    // Legacy v2 files still open and replay transparently with zero-alloc borrowed decoder
    let v2_tape = dir.path().join("v2_legacy.tape");
    let v2_manifest = dir.path().join("v2_legacy.manifest.json");
    let mut w2 = TapeWriter::open_or_create_with_options(
        &v2_tape,
        &v2_manifest,
        TAPE_FORMAT_VERSION_V2,
        true,
    )
    .unwrap();
    assert_eq!(w2.format_version(), TAPE_FORMAT_VERSION_V2);
    w2.append_fast(
        Venue::Kraken,
        Channel::KrakenBook,
        "BTC-USDT",
        1_731_000_000_000_000_000,
        None,
        &kraken_official_worked_example_json(),
    )
    .unwrap();
    w2.flush().unwrap();
    drop(w2);

    let mut scratch = AdapterScratch::new();
    let mut stream = TapeStream::open(&v2_tape, 0).unwrap();
    let rec = stream.read_next_borrowed().unwrap().unwrap();
    assert_eq!(rec.instrument, "BTC-USDT");
    let mut decoded = 0usize;
    decode_record_with_scratch(rec.venue, rec.channel, rec.raw_bytes, &mut scratch, |_| {
        decoded += 1;
    })
    .unwrap();
    assert_eq!(decoded, 1);
}

#[test]
fn non_monotonic_receipt_ns_idx_seek_and_empty_instrument_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let seg_dir = dir.path().join("out_of_order");
    let ckpt_path = dir.path().join("empty_inst.ckpt.json");

    let mut sink = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(2048)).unwrap();
    let payload = br#"{"E":1000,"U":100,"u":100,"b":[],"a":[]}"#;

    // Emit 160 frames spanning >2 INDEX_STRIDE (64) boundaries and multiple rolling segments.
    // Every 8th frame intentionally has a slightly earlier cross-venue receipt_ns than its peer!
    let base = 1_731_000_000_000_000_000u64;
    let target_oob_ts = base + 99_500_000u64;
    for i in 1..=160u64 {
        let ts = if i == 100 {
            target_oob_ts
        } else {
            base + i * 1_000_000
        };
        sink.append_fast(
            if i % 2 == 0 {
                Venue::Kraken
            } else {
                Venue::Binance
            },
            Channel::BinanceDiff,
            "ETH-USDT",
            ts,
            None,
            payload,
        )
        .unwrap();
    }
    sink.flush().unwrap();
    drop(sink);

    // Seeking by receipt_ns right after frame 99 (1_731_000_000_099_500_000) must NOT miss out-of-order ord 100
    let window = scan_raw_from_index(&seg_dir, AsOfTarget::ReceiptNs(target_oob_ts), 3).unwrap();
    assert!(window.records_returned >= 2);
    assert!(window.records.iter().any(|r| r.capture_ordinal == 100));

    // Replaying a non-present instrument with --save-checkpoint across multi-segment dir must save
    // the LAST segment name paired with durable_end_offset so resume succeeds cleanly!
    let (empty_out, _, _) =
        replay_tape(&seg_dir, "SOL-USDT", None, Some(&ckpt_path), None, 2000).unwrap();
    assert_eq!(empty_out.records_replayed, 0);
    let ckpt = ReplayCheckpoint::load_checked(&ckpt_path).unwrap();
    assert!(ckpt.segment_name.is_some());
    assert_ne!(ckpt.segment_name.as_deref(), Some("segment_000001.tape"));
    let (resumed_empty, _, _) =
        replay_tape(&seg_dir, "SOL-USDT", Some(&ckpt_path), None, None, 2000).unwrap();
    assert_eq!(resumed_empty.records_replayed, 0);
}

#[test]
fn crash_mid_segment_roll_never_double_counts_total_records() {
    let dir = tempfile::tempdir().unwrap();
    let seg_dir = dir.path().join("seg_recovery");
    let k_snap = kraken_official_worked_example_json();

    let mut sink1 = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024)).unwrap();
    for i in 0..10u64 {
        sink1
            .append_fast(
                Venue::Kraken,
                Channel::KrakenBook,
                "BTC-USDT",
                1_731_000_000_000_000_000 + i * 1_000_000,
                None,
                &k_snap,
            )
            .unwrap();
    }
    sink1.flush().unwrap();
    assert_eq!(sink1.manifest_total_records(), 10);
    drop(sink1);

    // Append torn trailing bytes to the active tail segment and reopen -> must recover cleanly with exact total_records
    let raw_manifest = std::fs::read_to_string(seg_dir.join("segments_manifest.json")).unwrap();
    let manifest: SessionManifest = serde_json::from_str(&raw_manifest).unwrap();
    let active_path = seg_dir.join(manifest.active_segment.unwrap());
    {
        let mut f = OpenOptions::new().append(true).open(&active_path).unwrap();
        f.write_all(&[0x30, 0x00, 0x00, 0x00, 0xAA, 0xBB, 0xCC])
            .unwrap();
        f.sync_all().unwrap();
    }

    let mut sink2 = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024)).unwrap();
    assert_eq!(sink2.recovered_torn_bytes(), 7);
    assert_eq!(sink2.manifest_total_records(), 10);
    for i in 10..15u64 {
        sink2
            .append_fast(
                Venue::Kraken,
                Channel::KrakenBook,
                "BTC-USDT",
                1_731_000_000_000_000_000 + i * 1_000_000,
                None,
                &k_snap,
            )
            .unwrap();
    }
    sink2.flush().unwrap();
    assert_eq!(sink2.manifest_total_records(), 15);
    assert!(sink2.durable_offset() >= TAPE_HEADER_LEN);
    drop(sink2);

    let mut verify_stream = UnifiedTapeStream::open(&seg_dir, 0).unwrap();
    let mut streamed = 0u64;
    for item in &mut verify_stream {
        let _ = item.unwrap();
        streamed += 1;
    }
    assert_eq!(streamed, 15);
}

#[tokio::test]
async fn live_rejects_invalid_pairs_unknown_symbols_and_splits_mixed_kraken_batch() {
    let dir = tempfile::tempdir().unwrap();
    let bad_err = LiveCaptureConfig::public_pairs(
        dir.path().join("bad.tape"),
        dir.path().join("bad.json"),
        None,
        vec!["BTC-USDT=bad_override".into()],
        1,
    );
    assert!(matches!(bad_err, Err(RecorderError::InvalidArgument(_))));

    let tape = dir.path().join("strict_sym.tape");
    let manifest = dir.path().join("strict_sym.manifest.json");

    // Mock HTTP REST for Binance
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = http_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let body =
                r#"{"lastUpdateId":100,"bids":[["45282.0","1.0"]],"asks":[["45286.0","1.0"]]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    // Binance mock sends valid BTCUSDT diff + unmapped XYZUSDT diff (must be counted and dropped!)
    let b_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_ws_addr = b_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = b_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            let ok_diff = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1731000000010,"U":99,"u":101,"b":[["45283.5","1.2"]],"a":[["45285.2","0.8"]]}}"#;
            let rogue_diff = r#"{"stream":"xyzusdt@depth@100ms","data":{"e":"depthUpdate","s":"XYZUSDT","E":1731000000015,"U":1,"u":2,"b":[["9.0","100.0"]],"a":[["10.0","100.0"]]}}"#;
            let _ = ws.send(Message::Text(ok_diff.into())).await;
            let _ = ws.send(Message::Text(rogue_diff.into())).await;
            tokio::time::sleep(Duration::from_millis(450)).await;
        }
    });

    // Kraken mock sends unmapped XRP/USD frame + heterogeneous batch mixing BTC/USDT and ETH/USDT in ONE message!
    let k_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k_ws_addr = k_ws_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = k_ws_listener.accept().await
            && let Ok(mut ws) = accept_async(stream).await
        {
            let _ = tokio::time::timeout(Duration::from_millis(80), ws.next()).await;
            let _ = tokio::time::timeout(Duration::from_millis(80), ws.next()).await;
            let rogue_k = r#"{"channel":"trade","type":"update","data":[{"symbol":"XRP/USD","price":"2.1","qty":"10.0","side":"buy","trade_id":1}]}"#;
            let mixed_trades = r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USDT","price":"45284.0","qty":"0.01","side":"buy","trade_id":10,"timestamp_ms":1731000000020},{"symbol":"ETH/USDT","price":"2850.0","qty":"0.20","side":"sell","trade_id":11,"timestamp_ms":1731000000025}]}"#;
            let _ = ws.send(Message::Text(rogue_k.into())).await;
            let _ = ws.send(Message::Text(mixed_trades.into())).await;
            tokio::time::sleep(Duration::from_millis(450)).await;
        }
    });

    let mut cfg = LiveCaptureConfig::public_pairs(
        tape.clone(),
        manifest,
        None,
        vec!["BTC-USDT".into(), "ETH-USDT".into()],
        1,
    )
    .unwrap();
    cfg.duration = Duration::from_millis(450);
    cfg.binance_ws_url = Some(format!("ws://{b_ws_addr}"));
    cfg.pairs[0].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.pairs[1].binance_rest_url = Some(format!("http://{http_addr}/api/v3/depth"));
    cfg.kraken_ws_url = format!("ws://{k_ws_addr}");

    let report = run_live_capture(cfg).await.unwrap();
    assert!(report.binance_unknown_symbol_frames >= 1);
    assert!(report.kraken_unknown_symbol_frames >= 1);

    // Ensure BTC-USDT best bid wasn't poisoned by XYZUSDT (9.0) or XRP/USD, and ETH-USDT received split trade!
    let (btc_out, _, _) = replay_tape(&tape, "BTC-USDT", None, None, None, 5000).unwrap();
    assert_eq!(btc_out.binance.validity, BookValidity::Valid);
    assert_ne!(
        btc_out
            .binance
            .top
            .bid_price
            .map(|p| p.format_canonical())
            .as_deref(),
        Some("9.0")
    );
    let eth_export = dir.path().join("eth_split");
    let eth_sum = export_for_workstation(&tape, &eth_export, "split-v1", "ETH-USDT", 5000).unwrap();
    assert_eq!(eth_sum.trade_count, 1);
}

#[test]
fn benchmark_suite_reports_high_sample_stats_and_durable_fsync_phase() {
    let report = run_benchmark_suite(256, 3, 1).unwrap();
    assert!(report.zero_alloc_tape_append.latency.sample_count >= 12);
    assert!(report.streaming_lz4_tape_replay.latency.sample_count >= 12);
    assert!(report.durable_group_commit_256.throughput_events_per_sec > 0.0);
    assert_eq!(
        report.full_parse_to_publish.final_book_digest,
        report.streaming_lz4_tape_replay.final_book_digest
    );
}
