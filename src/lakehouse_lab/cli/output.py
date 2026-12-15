"""Render successful results separately from diagnostics."""

import json


def render(result: dict, output_format: str) -> str:
    if output_format == "json":
        return json.dumps(result, sort_keys=True)
    lines = []
    for key, value in result.items():
        label = key.replace("_", " ").capitalize()
        if isinstance(value, dict):
            lines.append(label)
            lines.extend("  " + line for line in render(value, "text").splitlines())
        else:
            lines.append(f"{label:<22} {value}")
    return "\n".join(lines)
