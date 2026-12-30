# ADR 0001: The agent proposes a fix and does not apply it

**Status:** Accepted
**Date:** 2026-12-30

## Context

"Self-healing" pipelines that change a schema or replay data on their own can turn a small drift into lost records.

## Decision

1. Drift and quality checks are rules with a stable order.
2. The agent returns proposals and executes none of them.
3. Each proposal says whether it needs a named approver. Only quarantine does not, because it deletes nothing and can be undone.

## Consequences

A drift still needs something else to act. The README no longer says pipelines are healed automatically.
