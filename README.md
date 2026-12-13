# DataPipelineAgent

> Agentic ETL orchestrator — monitors data sources, detects schema drift, and auto-heals pipelines.

![CI](https://github.com/brianpelow/DataPipelineAgent/actions/workflows/ci.yml/badge.svg)
![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)
![Python](https://img.shields.io/badge/python-3.12+-green.svg)

## Overview

DataPipelineAgent is an agentic ETL orchestration system that continuously
monitors data pipelines, detects schema drift and quality degradation, and
proposes remediation within a stated authority boundary. It notifies
stakeholders and maintains an audit trail of all pipeline events.

Built for data engineering teams in regulated financial services and
manufacturing where data lineage, schema governance, and pipeline SLAs
are compliance requirements.

## Agents

- SchemaAgent - detects schema drift and column-level changes
- QualityAgent - monitors row counts, null rates, and value distributions
- HealAgent - proposes remediation; executes nothing itself
- NotifyAgent - routes alerts to the right stakeholders
- OrchestratorAgent - coordinates the full pipeline monitoring loop

## Authority boundary

HealAgent decides what should happen and returns it as proposals. It runs nothing. Each proposal says whether it is inside the agent's authority or needs a named person to approve it before any executor acts:

| Action | Needs approval | Why |
|--------|----------------|-----|
| Quarantine output | No | Contained and reversible: output is held, nothing is deleted |
| Deduplicate | Yes | Deletes rows |
| Schema rollback | Yes | Can drop columns and the data in them |
| Schema migration | Yes | Changes the contract for every consumer |
| Type change | Yes | Needs a person by definition |

This is least agency: an agent that could roll back a schema on its own judgment could destroy data on its own judgment. Approval-required proposals raise an `[APPROVAL REQUIRED]` notification. Earlier versions reported these actions as already done ("Previous version restored") when nothing had run.

## Quick start

```bash
pip install git+https://github.com/brianpelow/DataPipelineAgent
export ANTHROPIC_API_KEY=your_key
dp-agent monitor --pipeline payments-etl --source payments-db
dp-agent check-schema --pipeline payments-etl
dp-agent heal --pipeline payments-etl --issue schema-drift
```

## Configuration

| Variable | Description | Required |
|----------|-------------|----------|
| ANTHROPIC_API_KEY | Claude API key | No |
| DP_INDUSTRY | Industry context | No |

## License

Apache 2.0