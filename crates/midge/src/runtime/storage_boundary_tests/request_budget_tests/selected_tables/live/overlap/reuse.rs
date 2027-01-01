use super::super::flush::flush;
use super::*;

#[test]
fn should_reuse_unchanged_cloud_pins_when_installing_a_flush() -> MidgeResult<()> {
    check_post_publication_pins(&Publication::Flush)
}

#[test]
fn should_reuse_unchanged_cloud_pins_when_installing_a_compaction() -> MidgeResult<()> {
    check_post_publication_pins(&Publication::Compaction)
}

enum Publication {
    Flush,
    Compaction,
}

fn check_post_publication_pins(publication: &Publication) -> MidgeResult<()> {
    // Arrange: put two remote tables beyond L0 to keep them unchanged in
    // both a subsequent flush and a rewrite of overlapping L0 inputs.
    let fixture = Fixture::new(Dialect::GcsXml);
    let (arm, armed) = bounded(2);
    let (server, held) = paused_writer(&fixture, Pause::Control(armed));
    let (_runtime, handle) = start_writer(&fixture, &server)?;
    for key in [b"y".as_slice(), b"z"] {
        strict(&handle, key)?;
        flush(&handle, 0)?;
    }
    let promoted = handle.send_and_wait_timeout(
        RuntimeMsg::CompactAll {
            request_id: next_request_id()?,
        },
        TIMEOUT,
    )?;
    assert!(matches!(promoted, Some(RuntimeResponse::Ok { .. })));
    let (old_cut, old_view) = handle.snapshot_cache.load_family(0).unwrap();
    let originals = old_view.pinned_sst_names();
    assert_eq!(originals.len(), 2);
    if matches!(publication, Publication::Compaction) {
        strict(&handle, b"a")?;
        flush(&handle, 0)?;
    }
    let sequence = strict(&handle, b"a")?;
    let request_id = next_request_id()?;
    let message = match publication {
        Publication::Flush => RuntimeMsg::FlushMemtable {
            request_id,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        Publication::Compaction => {
            flush(&handle, 0)?;
            RuntimeMsg::CompactAll { request_id }
        }
    };
    arm.send(PauseAt::Reply).unwrap();
    let response = handle.router.register(request_id, message.kind_name());

    // Act: split the provider requests at the successful CAS.
    let started_at = fixture.state.lock().unwrap().requests.len();
    handle.send(message)?;
    let (_, committed) = held.recv_timeout(TIMEOUT).unwrap();
    let selected_at = fixture.state.lock().unwrap().requests.len();
    committed.send(()).unwrap();
    let result = response.recv_timeout(TIMEOUT).unwrap();
    assert!(matches!(result, RuntimeResponse::Ok { .. }), "{result:?}");

    // Assert: one control change selected the result. The provider confirmed
    // each metadata upload, so none was downloaded again.
    assert_published_once(&fixture, started_at, selected_at);
    // The unchanged versions keep their pins. The new output still
    // needs a HEAD and a tail read before this runtime can return success.
    let (_, installed) = handle.snapshot_cache.load_family(0).unwrap();
    let names = installed.pinned_sst_names();
    assert_eq!(names.len(), originals.len() + 1);
    assert!(originals.is_subset(&names));
    let output = names.difference(&originals).next().unwrap();
    assert_provider_reopened_only_output(&fixture, selected_at, &originals, output);
    assert_eq!(old_view.get(b"a", old_cut)?, None);
    assert_eq!(old_view.get(b"y", old_cut)?, Some(b"live".to_vec()));
    assert_eq!(installed.get(b"a", sequence)?, Some(b"live".to_vec()));
    assert_eq!(installed.get(b"z", sequence)?, Some(b"live".to_vec()));
    assert!(put(&handle, b"after", DurabilityPolicy::Strict)? > sequence);
    handle.shutdown(TIMEOUT)
}

fn assert_published_once(fixture: &Fixture, started_at: usize, selected_at: usize) {
    let requests = fixture.state.lock().unwrap().requests[started_at..].to_vec();
    let control = fixture.dialect.path(CloudObjectLayout::LEASE_OBJECT_KEY);
    let changes = requests
        .iter()
        .filter(|(verb, key)| verb == "PUT" && *key == control);
    assert_eq!(changes.count(), 1, "{requests:?}");
    let publishing = &requests[..selected_at - started_at];
    let staged: Vec<_> = publishing
        .iter()
        .filter(|(verb, key)| {
            verb == "PUT"
                && ["roots/", "MANIFEST-", "INTENTS-"]
                    .iter()
                    .any(|name| key.contains(name))
        })
        .map(|(_, key)| key)
        .collect();
    assert_eq!(staged.len(), 3, "{publishing:?}");
    assert!(
        !publishing
            .iter()
            .any(|(verb, key)| verb == "GET" && staged.contains(&key)),
        "{publishing:?}"
    );
}

fn assert_provider_reopened_only_output(
    fixture: &Fixture,
    selected_at: usize,
    originals: &std::collections::HashSet<String>,
    output: &str,
) {
    let object = |name: &str| fixture.dialect.path(&format!("sst/{name}"));
    let reads = fixture.state.lock().unwrap().requests[selected_at..].to_vec();
    for original in originals {
        let path = object(original);
        assert!(
            reads.iter().all(|(_, key)| *key != path),
            "{path}: {reads:?}"
        );
    }
    let output = object(output);
    for method in ["HEAD", "GET"] {
        assert_eq!(
            reads
                .iter()
                .filter(|(verb, key)| verb == method && *key == output)
                .count(),
            1,
            "{method} {output}: {reads:?}"
        );
    }
}
