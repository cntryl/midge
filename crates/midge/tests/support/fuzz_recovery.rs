use cntryl_midge::{Engine, OpenOptions};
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

// A newly seeded, empty FORMAT 11 database has exactly one intent stream.
// Catch fixture drift instead of mutating an unselected file.
pub fn seed_intents(path: &Path) -> String {
    let mut intents = std::fs::read_dir(path)
        .expect("read seeded directory")
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("INTENTS-"));
    let name = intents.next().expect("seed intent stream");
    assert!(intents.next().is_none(), "ambiguous seed intent stream");
    name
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
