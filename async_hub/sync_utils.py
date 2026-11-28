"""Synchronous utilities: CPU-bound transformation and blocking legacy I/O."""
import json
from pathlib import Path
from typing import Any


def normalize_record(kind: str, item: dict[str, Any]) -> dict[str, Any]:
    """Synchronous data transformation (no network or waiting)."""
    if kind == "users":
        return {
            "type": kind,
            "id": item.get("id"),
            "title": item.get("name"),
            "detail": item.get("email"),
        }
    if kind == "posts":
        return {
            "type": kind,
            "id": item.get("id"),
            "title": item.get("title"),
            "detail": (item.get("body") or "").replace("\n", " ")[:140],
        }
    return {
        "type": kind,
        "id": item.get("id"),
        "title": f"Comment by {item.get('name', 'unknown')}",
        "detail": item.get("email"),
    }


def save_report_sync(report: dict[str, Any], output_path: str) -> str:
    """Blocking file write, intentionally kept synchronous for to_thread demo."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return str(path.resolve())
