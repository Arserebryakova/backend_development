import json
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parent / "logs"


def append_json_line(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(data, ensure_ascii=False) + "\n")
