# Release Checklist

Use this checklist before publishing a release candidate or stable release.

## Run the automated qualification

In GitHub Actions, select **Release Qualification**, choose the candidate branch
or tag, and click **Run workflow**. The default needs no inputs. From the CLI:

```bash
gh workflow run release-qualification.yml --ref <candidate-ref>
```

The workflow must first be present on the default branch to appear as a manual
Actions entry. Each run checks the commit selected at dispatch, records its SHA,
and uploads a `release-result-<sha>-<attempt>` summary. Run it again after changing
the candidate, and qualify the resulting `main` commit before publication.
Verify the regular Ubuntu CI and CodeQL runs on that same SHA for the Linux
lint, build, workspace test, and serial fault-injection evidence. PRs that
change the release workflows, fuzz workflow, or test Dockerfile also run
Release Qualification against the proposed merge commit.

The four required workflows run in parallel. You can also dispatch each one
individually for focused verification.

| Workflow | Evidence |
| --- | --- |
| [Release macOS Checks](../../.github/workflows/release-macos.yml) | Default-feature unit tests and doctests run on one runner. Integration and fault-injection tests run on another. Each test executable runs serially. |
| [Release Cloud Checks](../../.github/workflows/release-cloud.yml) | Emulator health and resolved image digest, plus the full all-feature suite in a clean Docker build, including provider contracts, engine recovery, discovery histories and doc tests. The build stops after tests and retains the log. |
| [Release Package Checks](../../.github/workflows/release-package.yml) | Declared MSRV, no-default-feature Clippy, isolated provider features, unused dependencies, production dependency tree, optimized build, quick start, CLI verification and crate packaging |
| [Fuzz Qualification](../../.github/workflows/fuzz-qualification.yml) | Preserved inputs replay, parser targets run for 30 seconds each and the engine differential runs for five minutes with AddressSanitizer |

**Qualification result** fails if any required job failed, was cancelled, or was
skipped. Inspect failures and artifacts; a retry does not erase the previous
result. Container logs/emulator identity, package metadata/crate, and fuzz
corpus/failure artifacts are retained for 30 days. Attach the run link to the
release evidence and preserve artifacts longer when the release needs them.

`extended_fuzz_minutes` optionally adds 30, 60, or 240 minutes of differential
fuzzing after the bounded checks. It defaults to zero. The extended campaign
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

- [ ] **Release Qualification** passed on the candidate SHA; run link and artifacts reviewed
- [ ] the release PR has passing CI, Cloud, and GitHub-managed CodeQL checks on its current head
- [ ] the release PR is squash-merged and ordinary CI and CodeQL pass on the qualified `main` SHA
- [ ] after publishing, the release tag points to the qualified commit on `main`

- [ ] `cargo fmt --check`
- [ ] `cargo clippy --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic`
- [ ] `cargo clippy --workspace --all-targets --no-default-features -- -D warnings -D clippy::pedantic`
- [ ] Rust 1.97 MSRV checks pass
- [ ] Linux and macOS tests pass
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
