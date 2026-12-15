"""The draft router maps each draft service exception to one status code, with its message as
the detail. The services' behaviour is covered end to end in test_draft_routes.py and
test_draft_run_routes.py."""
from unittest.mock import patch

import pytest

from src.api.draft import DRAFT_ERROR_STATUS
from src.services import draft_control_service as control
from src.services.draft_run_service import DraftLauncherUnavailableError


@pytest.mark.parametrize(
    "error, expected_status",
    [
        (control.InvalidDraftRequestError, 400),
        (control.NoLiveDraftConfigError, 404),
        (control.DraftRunNotFoundError, 404),
        (control.DraftConflictError, 409),
        (control.DraftOperationError, 500),
        (DraftLauncherUnavailableError, 503),
        (control.DraftStopTimeoutError, 504),
    ],
)
def test_stop_maps_each_service_error_to_its_status(client, error, expected_status):
    with patch("src.services.draft_control_service.stop_draft", side_effect=error("why")):
        response = client.post("/v1/draft/stop", params={"league_id": "L1"})

    assert response.status_code == expected_status
    assert response.json() == {"detail": "why"}


def test_every_draft_error_has_a_status():
    draft_errors = {cls for cls in vars(control).values() if isinstance(cls, type) and issubclass(cls, control.DraftError)}
    assert draft_errors - {control.DraftError} <= set(DRAFT_ERROR_STATUS)

