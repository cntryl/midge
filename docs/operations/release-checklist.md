# Release Checklist

Use this checklist before publishing a release candidate or stable release.

## Run the required checks

There is no aggregate release workflow. Run each workflow on the candidate SHA
and record its run link and tested SHA. For a candidate ref, dispatch the test
and compatibility workflows individually:

```bash
gh workflow run qualification-cloud.yml --ref <candidate-ref>
gh workflow run qualification-macos.yml --ref <candidate-ref>
gh workflow run qualification-windows.yml --ref <candidate-ref>
gh workflow run qualification-fuzz.yml --ref <candidate-ref>
gh workflow run package-compatibility.yml --ref <candidate-ref>
```

`ci.yml` and GitHub-managed CodeQL provide the regular code-quality, Linux test,
and security checks. Verify those on the same candidate SHA. After merging,
verify CI and CodeQL again on the resulting `main` commit before publishing.

| Workflow | Evidence |
| --- | --- |
| [Cloud Qualification](../../.github/workflows/qualification-cloud.yml) | Sqrzl health and image identity, plus the serial all-feature suite in a clean Docker build. It covers provider contracts, engine recovery, WAL takeover, cloud discovery histories, and doctests. |
| [macOS Qualification](../../.github/workflows/qualification-macos.yml) | Workspace tests with failpoints enabled on native macOS. Test executables run serially. |
| [Windows Qualification](../../.github/workflows/qualification-windows.yml) | Workspace tests with failpoints enabled on native Windows, including platform-specific file and recovery paths. |
| [Fuzz Qualification](../../.github/workflows/qualification-fuzz.yml) | Preserved inputs replay, bounded runs of every registered target, and a five-minute engine differential campaign with AddressSanitizer. |
| [Package Compatibility](../../.github/workflows/package-compatibility.yml) | MSRV, feature configuration, production dependencies, quick start, CLI behavior, release build, and crate packaging. |

Review each run and its artifacts; separate successful runs do not imply a
combined pass unless they all tested the same candidate SHA. Cloud logs/emulator
identity, package metadata/crates, and fuzz corpus/failure artifacts are
retained for 30 days. Preserve artifacts longer when the release needs them.

`extended_minutes` optionally adds 30, 60, or 240 minutes of differential
fuzzing after the bounded checks in `qualification-fuzz.yml`. It defaults to
zero. The extended campaign
disables AddressSanitizer to explore more histories; the mandatory bounded
campaign retains it. If requested, an extended-campaign failure fails
qualification. No fixed multi-hour campaign is required for routine releases;
use longer campaigns when changed storage/recovery paths or fuzz findings
justify them, and review execution/coverage progress in the logs.

Performance baselines use the existing Cargo benchmarks and benchmark workflows
on a suitable quiet runner. They are reviewed separately and keep their
environment/sampler guards. An incomplete or noisy performance row cannot be
reported as accepted evidence from a green qualification run. The workflow
does not decide issue acceptance, supported topologies, promotion, or publication.

For 0.5.0, the owner deferred performance evidence to 0.6.0: the #929 baseline
matrix, #937 hybrid latency/lag/cost rows and #914 cold-start/performance
measurements. Keep their source attribution and inconclusive status; they do
not block this release. Correctness, recovery, fencing, compatibility and all
mandatory qualification jobs remain required.

## Review promotion and release evidence

- [ ] CI and GitHub-managed CodeQL pass on the candidate SHA
- [ ] cloud, macOS, Windows, fuzz, and package-compatibility runs pass on that same SHA
- [ ] the release PR is squash-merged and CI and CodeQL pass on the resulting `main` SHA
- [ ] after publishing, the release tag points to the qualified commit on `main`

- [ ] `cargo fmt --check`
- [ ] `cargo clippy --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic`
- [ ] `cargo clippy --workspace --all-targets --no-default-features -- -D warnings -D clippy::pedantic`
- [ ] Rust 1.97 MSRV checks pass
- [ ] Linux, macOS, and Windows tests pass
- [ ] each provider-only feature check passes (`cloud-aws`, `cloud-azure`, `cloud-gcp`, `cloud-oci`)
- [ ] `cargo test --workspace --all-features`
- [ ] `cargo test --workspace --all-features --doc`
- [ ] `cargo check --example documented_quick_start --all-features`
- [ ] `cargo machete`
- [ ] `cargo package --workspace --locked`
- [ ] with the local Sqrzl fixture running, `docker buildx build --network=host --output type=cacheonly --file Dockerfile.tests .`
- [ ] `cargo test --test fault_injection --all-features -- --test-threads=1`
- [ ] `cntryl-tools validate-tests`
- [ ] default `cargo tree --edges normal` and `cargo check --release` exclude `fail`
- [ ] Sqrzl `/healthz` responds successfully
- [ ] Sqrzl provider and provider-engine suites run with the `sqrzl-tests`
      feature and pass (an unreachable emulator fails hard)
- [ ] known differences found by manual real-cloud integration testing are
      recorded, reproduced in Sqrzl where applicable, and covered by Midge tests
- [ ] every registered fuzz target completed a bounded smoke run
- [ ] current contract docs present:
      `docs/user-guides/transaction-durability-contract.md`,
      `docs/development/support-matrix.md`,
      `docs/development/cloud-qualification-policy.md`,
      `docs/development/format-compatibility.md`,
      `docs/development/release-policy.md`,
      `docs/operations/operator-runbook.md`,
      `docs/operations/release-checklist.md`
- [ ] `cargo run --bin midge -- verify --json <database>` passes on a database the release candidate wrote, and prior-format fixtures under `tests/fixtures/compatibility/` are rejected with `CompatibilityError`
- [ ] changelog updated
- [ ] migration guide updated
- [ ] rollback statement added to release notes
- [ ] supported/stable matrix reviewed
- [ ] known-risk summary attached

## Publish the workspace

Confirm that `main` is clean and points to the qualified commit. Read the
version from Cargo metadata and confirm that all five packages share it.
`cargo publish --workspace --locked` publishes the workspace in dependency
order. Verify every package version on crates.io before tagging the qualified
commit. If publication stops partway through, check the registry to identify
which uploads succeeded before retrying.

Do not call a release production-ready unless qualification evidence is attached and the support matrix says the targeted topology is in scope.
