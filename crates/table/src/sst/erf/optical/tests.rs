use super::{BeamSignature, GlobalOpticalField, SPECTRUM_LANES};
use cntryl_midge_core::common::MidgeResult;

#[test]
fn should_cancel_only_the_retired_beam_when_files_share_a_key() -> MidgeResult<()> {
    // Arrange
    let mut older = BeamSignature::default();
    older.insert(b"shared")?;
    older.insert(b"older")?;
    let mut newer = BeamSignature::default();
    newer.insert(b"shared")?;
    newer.insert(b"newer")?;
    let mut field = GlobalOpticalField::default();
    field.add(&older)?;
    field.add(&newer)?;
    let before = field.response(b"shared");

    // Act
    field.subtract(&older)?;

    // Assert
    assert!(field.may_contain(b"shared"));
    assert!(field.may_contain(b"newer"));
    assert!(!field.may_contain(b"older"));
    assert!(field.response(b"shared") < before);
    field.subtract(&newer)?;
    assert_eq!(field.response(b"shared"), 0);
    assert!(!field.may_contain(b"shared"));
    assert!(field.subtract(&newer).is_err());
    Ok(())
}

#[test]
fn should_preserve_a_key_when_destructive_interference_makes_its_response_negative(
) -> MidgeResult<()> {
    // Arrange: find an actual Gold code with the most negative correlation.
    let mut signal = BeamSignature::default();
    signal.insert(b"target")?;
    let mut field = GlobalOpticalField::default();
    field.add(&signal)?;
    assert_eq!(SPECTRUM_LANES, 1024);
    assert_eq!(field.response(b"target"), 1023);
    let interferer = (0_u32..1024)
        .map(u32::to_le_bytes)
        .find(|key| field.response(key) == -65)
        .expect("the preferred pair has a negative cross-correlation");
    let mut noise = BeamSignature::default();
    noise.insert(&interferer)?;

    // Act: sixteen other SSTs share the interfering key.
    for _ in 0..16 {
        field.add(&noise)?;
    }

    // Assert
    assert!(field.response(b"target") < 0);
    assert!(field.may_contain(b"target"));
    assert!(field.may_contain(&interferer));
    Ok(())
}
