import importlib.util
from pathlib import Path

MODULE = Path(__file__).resolve().parents[1] / "producer" / "clickstream_producer.py"
spec = importlib.util.spec_from_file_location("clickstream_producer", MODULE)
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


def test_generated_event_has_required_fields():
    event = producer.make_event(1)
    required = {
        "event_id", "user_id", "session_id", "timestamp", "page_url",
        "product_category", "action_type", "dwell_time_sec",
        "cart_value_usd", "device_type"
    }
    assert required.issubset(event.keys())
    assert event["action_type"] in producer.ACTIONS
