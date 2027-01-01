use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::path::Path;
use std::time::Duration;

pub fn seed_db(path: &Path) {
    let _ = std::fs::create_dir_all(path);
    let result = Engine::open(
        OpenOptions::local(path)
            .build()
            .expect("build strict recovery options"),
    );
    finish_open(result);
}

// A newly seeded, empty FORMAT 12 database has exactly one file of each kind.
// Catch fixture drift instead of mutating an unselected file.
fn only_file(path: &Path, prefix: &str) -> String {
    let mut files = std::fs::read_dir(path)
        .expect("read seeded directory")
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(prefix));
    let name = files.next().expect("seeded file");
    assert!(files.next().is_none(), "ambiguous seeded {prefix} file");
    name
}

pub fn seed_intents(path: &Path) -> String {
    only_file(path, "INTENTS-")
}

pub fn seed_manifest(path: &Path) -> String {
    only_file(path, "MANIFEST-")
}

/// Seed one selected WAL segment that holds rows. Return its name and the
/// length of its header.
pub fn seed_wal(path: &Path) -> (String, usize) {
    std::fs::create_dir_all(path).expect("create seed directory");
    let mut engine = Engine::open(OpenOptions::local(path).build().expect("seed options"))
        .expect("open seed database");
    let name = only_file(path, "WAL-");
    let length = || std::fs::read(path.join(&name)).expect("seeded WAL").len();
    let header = length();
    let family = engine.get_column_family("default").expect("default family");
    for index in 0..8_u8 {
        let mut transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin seed row");
        transaction
            .put(vec![index], vec![index; 64], None)
            .expect("put seed row");
        transaction
            .commit(WriteOptions::strict())
            .expect("seed row");
    }
    engine.shutdown(Duration::from_secs(5)).expect("close seed");
    assert!(length() > header, "seed rows left the selected segment");
    (name, header)
}

/// Lay `data` over the records of a seeded WAL. The selected length stays
/// covered, so recovery decodes the frames before it checks the digest.
pub fn overlay_wal_records(path: &Path, name: &str, header: usize, data: &[u8]) {
    let mut bytes = std::fs::read(path.join(name)).expect("read seeded WAL");
    let end = header + data.len();
    bytes.resize(bytes.len().max(end), 0);
    bytes[header..end].copy_from_slice(data);
    write_relative(path, name, &bytes);
}

pub fn write_relative(path: &Path, relative: &str, data: &[u8]) {
    let file_path = path.join(relative);
    if let Some(parent) = file_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(file_path, data);
}

pub fn exercise_open_and_verify(path: &Path) {
    let _ = cntryl_midge::StorageVerifier::verify_path(path);
    let result = Engine::open(
        OpenOptions::local(path)
            .build()
            .expect("build strict recovery options"),
    );
    finish_open(result);
}

fn finish_open(result: cntryl_midge::MidgeResult<Engine>) {
    if let Ok(mut engine) = result {
        // Drop delegates teardown to a detached reaper. Complete it before
        // mutating this fixture or opening the next recovery attempt.
        engine
            .shutdown(Duration::from_secs(5))
            .expect("successful fuzz open must finish shutdown");
    }
}
