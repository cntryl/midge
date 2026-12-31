#![no_main]

use libfuzzer_sys::fuzz_target;

mod common;

fuzz_target!(|data: &[u8]| {
    let dir = tempfile::tempdir().expect("tempdir");
    let (wal, header) = common::seed_wal(dir.path());
    common::overlay_wal_records(dir.path(), &wal, header, data);
    common::exercise_open_and_verify(dir.path());
});
