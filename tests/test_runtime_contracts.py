"""验证 Ledger 输入契约；不模拟或宣称数据库 OCC 已实现。"""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from runtime.result_store import ActionLedger, LedgerItem, LedgerUpdate


def test_update_requires_expected_revision() -> None:
    with pytest.raises(ValidationError) as exc:
        LedgerUpdate.model_validate(
            {
                "ledger_id": str(uuid4()),
                "execution_id": str(uuid4()),
                "items": [],
                "diff": {},
                "artifact_refs": [],
            }
        )
    assert any(error["loc"] == ("expected_revision",) for error in exc.value.errors())


@pytest.mark.parametrize("revision", [-1, -10])
def test_update_rejects_negative_revision(revision: int) -> None:
    with pytest.raises(ValidationError):
        LedgerUpdate(
            ledger_id=uuid4(),
            execution_id=uuid4(),
            expected_revision=revision,
            items=[],
            diff={},
            artifact_refs=[],
        )


def test_ledger_round_trip_preserves_items_and_evidence() -> None:
    item = LedgerItem(
        item_id=uuid4(),
        question="取消请求是否提交？",
        status="OPEN",
        finding="尚无权威凭据",
        artifact_refs=[uuid4()],
    )
    ledger = ActionLedger(
        ledger_id=uuid4(),
        task_id=uuid4(),
        action_node_id=uuid4(),
        revision=2,
        items=[item],
        updated_at=datetime.now(UTC),
    )
    restored = ActionLedger.model_validate_json(ledger.model_dump_json())
    assert restored == ledger
    assert restored.items[0].artifact_refs == item.artifact_refs


@pytest.mark.parametrize("revision", [True, False, 1.0, "1"])
def test_update_rejects_coerced_revision(revision: object) -> None:
    with pytest.raises(ValidationError) as exc:
        LedgerUpdate.model_validate(
            {
                "ledger_id": str(uuid4()),
                "execution_id": str(uuid4()),
                "expected_revision": revision,
                "items": [],
                "diff": {},
                "artifact_refs": [],
            }
        )
    assert any(error["loc"] == ("expected_revision",) for error in exc.value.errors())
