# Changelog

## [Unreleased]

## 2026-12-30

### Fixed
- Drift results came back in a different order on each run.
- The README documented a `heal` command that does not exist.

### Changed
- Removed model and API key settings that nothing read.

### Added
- First architecture decision record: the agent proposes a fix and does not apply it.
- Security policy.

### Security
- GitHub Actions are pinned to commit hashes, and workflows run with read-only tokens unless a job needs more.
- The dependency lock file is committed, checked in CI and refreshed.

## [0.2.0] - 2026-12-13

### Changed
- HealAgent proposes actions and states an authority boundary. Only quarantine is within the agent's authority; dedup, schema rollback, schema migration and type changes need a named approver. `HealAction` carries `requires_approval` and `executed` (always false) in place of `success`.

### Fixed
- Heal actions reported outcomes that never happened ("Previous version restored", "Migration script generated and applied") although the agent executes nothing. Details now describe the proposal.
- The README said the agent autonomously triggers remediation.

## [0.1.0] - 2026-04-12

### Added
- Agentic ETL orchestration engine
- Schema drift detection agent
- Pipeline health monitor
- Auto-heal agent with rollback capability
- Stakeholder notification agent
- CLI entry point
- Nightly agent workflow