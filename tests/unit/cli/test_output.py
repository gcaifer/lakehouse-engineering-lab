import json

from lakehouse_lab.cli.output import render


def test_nested_result():
    result = {
        "status": "pending",
        "pending_request": {"mode": "initial"},
        "verified": False,
    }
    assert json.loads(render(result, "json")) == result
    text = render(result, "text")
    assert "Pending request" in text and "initial" in text
