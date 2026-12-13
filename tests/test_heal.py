"""The heal agent's authority boundary."""

from __future__ import annotations

from dpagent.agents.heal import AUTHORITY, determine_heal_actions
from dpagent.core.config import AgentConfig
from dpagent.models.pipeline import QualityMetrics, SchemaDrift


def _drift(**kw) -> SchemaDrift:
    base = dict(pipeline="p", has_drift=True, removed_columns=[], added_columns=[], type_changes=[])
    base.update(kw)
    return SchemaDrift(**base)


def test_nothing_is_ever_executed() -> None:
    actions = determine_heal_actions(
        _drift(removed_columns=["ssn"], type_changes=["amount: int->str"]), None, AgentConfig()
    )
    assert actions
    assert all(a.executed is False for a in actions)


def test_schema_rollback_needs_approval() -> None:
    actions = determine_heal_actions(_drift(removed_columns=["ssn"]), None, AgentConfig())
    rollback = next(a for a in actions if a.action_type == "schema_rollback")
    assert rollback.requires_approval is True


def test_only_quarantine_is_within_agent_authority() -> None:
    assert [k for k, needs in AUTHORITY.items() if not needs] == ["quarantine"]


def test_no_detail_claims_an_action_happened() -> None:
    drift = _drift(removed_columns=["a"])
    actions = determine_heal_actions(drift, None, AgentConfig())
    actions += determine_heal_actions(_drift(added_columns=["b"]), None, AgentConfig())
    for a in actions:
        assert not any(
            w in a.details.lower() for w in ("restored", "applied", "queued", "initiated")
        )


def test_quarantine_is_proposed_without_approval_but_dedup_is_not() -> None:
    quality = QualityMetrics(pipeline="p", quality_score=40, duplicate_count=12)
    actions = {a.action_type: a for a in determine_heal_actions(None, quality, AgentConfig())}
    assert actions["quarantine"].requires_approval is False
    assert actions["dedup"].requires_approval is True
    assert all(not a.executed for a in actions.values())
