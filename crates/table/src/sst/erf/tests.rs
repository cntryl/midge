use super::{Erf, Probe};
use cntryl_midge_core::common::MidgeResult;

#[test]
fn should_reject_a_nonmember_when_two_keys_share_one_bucket() -> MidgeResult<()> {
    // Arrange
    let mut filter = Erf::new(1)?;
    filter.insert(b"alpha", 3)?;
    filter.insert(b"beta", 7)?;

    // Act
    let probes = [b"alpha".as_slice(), b"beta", b"gamma"].map(|key| filter.probe(key));

    // Assert
    assert_eq!(
        probes,
        [Probe::Candidate(3), Probe::Candidate(7), Probe::Absent]
    );
    Ok(())
}

#[test]
fn should_keep_both_files_possible_when_the_same_key_occurs_twice() -> MidgeResult<()> {
    // Arrange
    let mut filter = Erf::new(1)?;
    filter.insert(b"alpha", 3)?;
    filter.insert(b"alpha", 7)?;

    // Act
    let shared = filter.probe(b"alpha");
    let missing = filter.probe(b"beta");

    // Assert
    assert_eq!(shared, Probe::Ambiguous);
    assert_eq!(missing, Probe::Absent);
    Ok(())
}

#[test]
fn should_preserve_membership_when_a_bucket_overflows() -> MidgeResult<()> {
    // Arrange
    let mut filter = Erf::new(1)?;
    for key in [b"a", b"b", b"c"] {
        filter.insert(key, 1)?;
    }

    // Act
    let probes = [b"a", b"b", b"c", b"d"].map(|key| filter.probe(key));

    // Assert
    assert_eq!(probes, [Probe::Ambiguous; 4]);
    Ok(())
}

#[test]
fn should_reject_zero_buckets_when_constructing_a_filter() {
    assert!(Erf::new(0).is_err());
}

#[test]
fn should_recover_the_surviving_file_when_a_contribution_is_subtracted() -> MidgeResult<()> {
    // Arrange
    let mut live = Erf::new(1)?;
    live.insert(b"alpha", 65_520)?;
    let mut retiring = Erf::new(1)?;
    retiring.insert(b"alpha", 7)?;
    retiring.insert(b"beta", 7)?;

    // Act
    live.add(&retiring)?;
    assert_eq!(live.probe(b"beta"), Probe::Ambiguous);
    live.subtract(&retiring)?;

    // Assert
    assert_eq!(live.probe(b"alpha"), Probe::Candidate(65_520));
    assert_eq!(live.probe(b"beta"), Probe::Absent);
    Ok(())
}

#[test]
fn should_leave_the_filter_intact_when_a_subtraction_would_underflow() -> MidgeResult<()> {
    // Arrange
    let mut live = Erf::new(1)?;
    live.insert(b"alpha", 3)?;
    let mut retiring = Erf::new(1)?;
    retiring.insert(b"alpha", 3)?;
    retiring.insert(b"beta", 7)?;

    // Act
    let subtraction = live.subtract(&retiring);
    let addition = live.add(&Erf::new(2)?);

    // Assert
    assert!(subtraction.is_err());
    assert!(addition.is_err());
    assert_eq!(live.probe(b"alpha"), Probe::Candidate(3));
    Ok(())
}

#[test]
fn should_route_a_simple_root_when_file_sums_wrap_the_field() -> MidgeResult<()> {
    // Arrange
    let mut live = Erf::new(1)?;
    live.insert(b"alpha", 65_520)?;
    let mut second = Erf::new(1)?;
    second.insert(b"beta", 65_519)?;

    // Act
    live.add(&second)?;

    // Assert
    assert_eq!(live.probe(b"alpha"), Probe::Candidate(65_520));
    assert_eq!(live.probe(b"beta"), Probe::Candidate(65_519));
    assert!(live.insert(b"gamma", 65_521).is_err());
    assert_eq!(live.probe(b"gamma"), Probe::Absent);
    Ok(())
}
