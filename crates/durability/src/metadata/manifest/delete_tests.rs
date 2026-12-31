use super::*;

#[test]
fn should_keep_active_identity_when_delete_confirmation_targets_live_sst() {
    // Arrange
    let mut manifest = Manifest::default();
    let original = FileMeta {
        name: cntryl_midge_core::cloud_layout::file_name(0, 1, 7),
        ..FileMeta::default()
    };
    manifest.add_file(original.clone());

    // Act
    let result = manifest.apply_edit(&ManifestEdit::CompleteSstDelete {
        file: original.clone(),
    });

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert!(manifest.files[0].same_identity(&original));
}

#[test]
fn should_reject_identity_reuse_when_retirement_and_add_share_a_batch() {
    // Arrange
    let mut manifest = Manifest::default();
    let original = FileMeta {
        name: cntryl_midge_core::cloud_layout::file_name(0, 1, 7),
        level: 1,
        ..FileMeta::default()
    };
    manifest.add_file(original.clone());
    let before = serde_json::to_value(&manifest).unwrap();

    // Act
    let result = manifest.apply_edit(&ManifestEdit::Batch(vec![
        ManifestEdit::RemoveSst {
            name: original.name.clone(),
        },
        ManifestEdit::AddSst(original),
    ]));

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(serde_json::to_value(&manifest).unwrap(), before);
}
