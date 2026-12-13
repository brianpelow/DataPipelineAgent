"""Heal agent: proposes remediation, within a stated authority boundary.

The agent decides what should happen; it does not do it. Every action it
returns is a proposal, and AUTHORITY says which proposals an executor may
carry out on its own and which need a named person to approve first.

The boundary follows least agency. Only quarantine is inside the agent's
authority: it is contained (output is held, nothing is deleted) and fully
reversible. Anything that changes a schema or deletes data needs approval,
because an agent that can roll back a schema on its own judgment can destroy
data on its own judgment.
"""

from __future__ import annotations

from dpagent.core.config import AgentConfig
from dpagent.models.pipeline import HealAction, QualityMetrics, SchemaDrift

# action_type -> requires a named approver before execution
AUTHORITY: dict[str, bool] = {
    "quarantine": False,  # contained and reversible: within the agent's authority
    "dedup": True,  # deletes rows
    "schema_rollback": True,  # can drop columns and their data
    "schema_migration": True,  # changes the contract for every consumer
    "schema_alert": True,  # type changes need a person by definition
}


def _proposal(action_type: str, **fields) -> HealAction:
    return HealAction(
        action_type=action_type, requires_approval=AUTHORITY.get(action_type, True), **fields
    )


def determine_heal_actions(
    drift: SchemaDrift | None,
    quality: QualityMetrics | None,
    config: AgentConfig,
) -> list[HealAction]:
    """Propose remediation actions. Nothing is executed here."""
    actions = []

    if drift and drift.has_drift:
        if drift.removed_columns:
            actions.append(
                _proposal(
                    "schema_rollback",
                    description=(
                        "Roll back schema: removed columns detected: "
                        f"{', '.join(drift.removed_columns)}"
                    ),
                    pipeline=drift.pipeline,
                    details="Proposed: restore the previous schema version. Needs approval.",
                )
            )
        elif drift.added_columns:
            actions.append(
                _proposal(
                    "schema_migration",
                    description=(
                        f"Apply schema migration: new columns {', '.join(drift.added_columns)}"
                    ),
                    pipeline=drift.pipeline,
                    details="Proposed: generate and apply a migration. Needs approval.",
                )
            )
        if drift.type_changes:
            actions.append(
                _proposal(
                    "schema_alert",
                    description=(
                        "Type change detected, requires manual review: "
                        f"{', '.join(drift.type_changes)}"
                    ),
                    pipeline=drift.pipeline,
                    details="Type changes need a person to review.",
                )
            )

    if quality and quality.quality_score < 70:
        actions.append(
            _proposal(
                "quarantine",
                description=(
                    f"Quarantine pipeline output - quality score {quality.quality_score}/100"
                ),
                pipeline=quality.pipeline,
                details="Proposed: hold this output for investigation. Within agent authority.",
            )
        )
        if quality.duplicate_count > 0:
            actions.append(
                _proposal(
                    "dedup",
                    description=f"Run deduplication on {quality.duplicate_count} duplicate rows",
                    pipeline=quality.pipeline,
                    details="Proposed: deduplicate. Deletes rows, so needs approval.",
                )
            )

    return actions
