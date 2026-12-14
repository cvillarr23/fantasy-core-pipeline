"""trigger_service ordering: guards run before anything is persisted, and an accepted
action is persisted, linked and audited before its one delivery attempt."""
import time
from unittest.mock import patch

import pytest

from src.schemas.triggers import DraftPickTriggerPayload, WaiverTriggerPayload
from src.services import trigger_service

DRAFT = dict(team_id="8", player_id="4046", name="Player", position="RB", pro_team="KC")
CLAIM = dict(team_id="8", player_id="4046", name="Player", team="KC")


def _recording(order):
    """Patches every side effect of accept_durable to append its name to `order`."""
    def create(queue, body, identity, depends_on=None):
        order.append("persist")
        return identity

    return [
        patch("src.services.activity_service.create_action", side_effect=create),
        patch("src.services.run_log_service.link", side_effect=lambda *a, **k: order.append("link")),
        patch.object(trigger_service, "record_bot_decision", side_effect=lambda **k: order.append("audit")),
        patch("src.services.activity_runner.publish_one", side_effect=lambda i: order.append("publish")),
    ]


def test_accept_durable_persists_links_and_audits_before_delivering():
    order = []
    patches = _recording(order)
    for p in patches:
        p.start()
    try:
        result = trigger_service.accept_durable(
            "waiver_actions", WaiverTriggerPayload(**CLAIM), run_id="run-1"
        )
    finally:
        for p in patches:
            p.stop()

    assert order == ["persist", "link", "audit", "publish"]
    assert result["status"] == "accepted"


def test_undelivered_draft_target_is_persisted_and_reported():
    with patch("src.services.activity_service.create_action", return_value="saved"), \
         patch("src.services.activity_runner.publish_one", side_effect=RuntimeError("broker")):
        with pytest.raises(trigger_service.DraftTargetUndeliveredError):
            trigger_service.accept_durable("draft_targets", DraftPickTriggerPayload(**DRAFT))


@pytest.mark.parametrize("payload,error", [
    ({**DRAFT, "league_id": "L1", "pick_number": 6}, trigger_service.PickSlotFilledError),
    ({**DRAFT, "expires_at": time.time() - 1}, trigger_service.PickDeadlinePassedError),
])
def test_draft_pick_guards_run_before_anything_is_persisted(payload, error):
    with patch.object(trigger_service, "reject_internal_player_id"), \
         patch.object(trigger_service, "pick_slot_already_filled", side_effect=lambda l, n: n == 6), \
         patch.object(trigger_service, "accept_durable") as accept:
        with pytest.raises(error):
            trigger_service.submit_draft_pick(DraftPickTriggerPayload(**payload))
    accept.assert_not_called()


def test_internal_player_id_is_rejected_before_anything_is_persisted():
    with patch.object(trigger_service, "reject_internal_player_id",
                      side_effect=trigger_service.InternalPlayerIdError("internal")), \
         patch.object(trigger_service, "accept_durable") as accept:
        with pytest.raises(trigger_service.InternalPlayerIdError):
            trigger_service.submit_draft_pick(DraftPickTriggerPayload(**DRAFT))
    accept.assert_not_called()


def test_chained_claim_checks_its_ir_move_first_and_is_held_on_it():
    order = []
    with patch.object(trigger_service, "ir_move_to_wait_for",
                      side_effect=lambda p: order.append("dependency") or "ir-1"), \
         patch.object(trigger_service, "reject_internal_player_id",
                      side_effect=lambda *a: order.append("namespace")), \
         patch.object(trigger_service, "reject_player_rostered_elsewhere",
                      side_effect=lambda p: order.append("ownership")), \
         patch.object(trigger_service, "accept_durable",
                      side_effect=lambda *a, **k: order.append(("accept", k["depends_on"]))):
        trigger_service.submit_waiver_claim(WaiverTriggerPayload(**CLAIM, after_tracking_id="ir-1"))

    assert order == ["dependency", "namespace", "ownership", ("accept", "ir-1")]


def test_chained_claim_with_a_drop_is_refused():
    with pytest.raises(trigger_service.ChainedClaimNotAddOnlyError):
        trigger_service.ir_move_to_wait_for(
            WaiverTriggerPayload(**CLAIM, drop_player_id="9999", after_tracking_id="ir-1")
        )


def test_unreadable_ir_move_fails_closed():
    with patch("src.services.activity_service.require_ir_move", side_effect=RuntimeError("db down")):
        with pytest.raises(trigger_service.DependencyUnavailableError):
            trigger_service.ir_move_to_wait_for(WaiverTriggerPayload(**CLAIM, after_tracking_id="ir-1"))
