use super::control;
use crate::selection::remote::ControlStore;
use cntryl_midge_core::simulation::clock::SimulatedClock;
use cntryl_midge_core::{MidgeResult, OperationDeadline};
use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};
use std::time::Duration;

fn deadline() -> OperationDeadline {
    OperationDeadline::from_budget(Duration::from_secs(10))
}

fn replace(store: &ControlStore, body: &[u8]) -> MidgeResult<bool> {
    let current = store.handoff_message(&deadline())?;
    let version = current.as_ref().map(|(_, version)| version);
    store.replace_handoff_message(version, body, &deadline())
}

#[test]
fn should_read_a_whole_handoff_message_when_it_is_being_replaced() -> MidgeResult<()> {
    // Arrange: every message repeats one byte, so a mixed read would show.
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let (writer, reader) = (control(&cloud, &clock), control(&cloud, &clock));
    assert!(replace(&writer, &[0; 64])?);

    // Act: one participant polls while the other keeps replacing it.
    let messages = std::thread::scope(|threads| {
        let replaced = threads.spawn(|| {
            (0..2_000_u32).try_for_each(|n| {
                replace(&writer, &[n.to_le_bytes()[0]; 64]).map(|replaced| assert!(replaced))
            })
        });
        let mut messages = Vec::new();
        while !replaced.is_finished() {
            messages.push(reader.handoff_message(&deadline()));
        }
        replaced.join().expect("replacing participant")?;
        messages.into_iter().collect::<MidgeResult<Vec<_>>>()
    })?;

    // Assert
    assert_ne!(messages.len(), 0);
    for message in messages {
        let (body, _) = message.expect("the message is never removed");
        assert_eq!(body, vec![body[0]; 64]);
    }
    Ok(())
}
