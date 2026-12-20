from app.schemas import LogEvent

def test_event_defaults():
    event = LogEvent(service="unit-test", message="hello")
    assert event.level == "INFO"
    assert event.event_id
    assert event.timestamp.tzinfo is not None
