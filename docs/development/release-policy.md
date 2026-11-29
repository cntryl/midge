# Release Policy

This document defines how Midge moves from development builds to release candidates and stable releases.

## Branching Model

- `main`: default and release branch. Squash-merge PRs after checks pass on their current head.
- `release-candidate/*`: optional release hardening branches with frozen durability semantics and format/API changes. Merge through a PR into `main`.
- tagged releases: create tags from commits on `main` only after qualification and release checks pass

`ci.yml` and GitHub-managed CodeQL run on PRs into `main`. The cloud, platform
(macOS and Windows), and fuzz qualification workflows run independently;
`qualification-package.yml` checks the published package and supported feature
configurations. Record successful runs for the same candidate SHA, then verify
ordinary CI and CodeQL on the resulting `main` commit before tagging or
publishing.

## Versioning Rules

### Pre-1.0

- patch releases should be low-risk
- minor releases may still change API or on-disk behavior, but changes must be documented

### 1.x

- patch: bug fixes and low-risk operational/documentation changes only
- minor: additive changes allowed, no breaking supported API or format changes
- major: required for breaking API or supported format changes

## Mandatory Gates

Every release candidate must pass:

- `cargo clippy --all-targets -- -D warnings`
- full test suite
- trust-critical smoke suite
- compatibility smoke suite
- cloud, platform, fuzz, and package qualification workflows on the candidate commit
- documentation consistency review

The [release checklist](../operations/release-checklist.md) describes the
workflow and the remaining human review. Routine qualification includes corpus
replay and bounded differential fuzzing. Extended fuzz campaigns are optional
and selected according to the change and recent findings. Performance evidence
requires a suitable measurement environment and is reviewed separately; noisy
hosted measurements do not become release evidence through a green workflow.
The owner deferred the 0.5.0 baseline matrix, hybrid latency/lag/cost evidence
and cold-start performance measurements to 0.6.0. They remain unfinished and
do not block 0.5.0. Correctness, recovery, fencing, compatibility and mandatory
automated qualification remain required.

## Qualification Evidence

Before promoting a release candidate:

- attach qualification results
- attach migration note
- attach rollback statement
- attach known-risk summary

## Rollback Rule

Every release note must explicitly state one of:

- rollback supported
- rollback supported with constraints
- rollback unsupported; restore from backup/export only

## 1.0 Declaration Rule

Do not declare `1.0` until there has been at least one release-candidate cycle with:

- no core durability semantic changes
- no supported format changes
- stable migration and rollback guidance
- qualification gates passing across supported production platforms
