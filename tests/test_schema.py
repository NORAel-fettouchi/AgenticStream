import pytest

from ingestion.schemas.event import EventValidationError, validate_event

VALID = {
    "event_id": "test-001",
    "source": "github",
    "event_type": "issue_opened",
    "repository": "owner/project",
    "event_time": "2026-12-24T18:00:00Z",
    "payload": {"title": "Test issue"},
}


def test_valid_event():
    assert validate_event(VALID) == VALID


def test_repository_is_optional():
    validate_event({k: v for k, v in VALID.items() if k != "repository"})


@pytest.mark.parametrize("field", ["event_id", "source", "event_type", "event_time", "payload"])
def test_missing_field(field):
    with pytest.raises(EventValidationError, match=field):
        validate_event({k: v for k, v in VALID.items() if k != field})


@pytest.mark.parametrize("change", [
    {"event_id": ""},
    {"source": 12},
    {"event_time": "yesterday"},
    {"event_time": "2026-12-24T18:00:00"},  # no time zone
    {"payload": "text"},
    {"extra": 1},
])
def test_invalid_value(change):
    with pytest.raises(EventValidationError):
        validate_event({**VALID, **change})
