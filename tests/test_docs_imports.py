"""Every `from taskiq_flow... import X` shown in the docs must resolve."""

import importlib
import re
from pathlib import Path

import pytest

DOCS = Path(__file__).resolve().parent.parent / "docs"
IMPORT_RE = re.compile(
    r"from (taskiq_flow[\w.]*) import \(?([\w, \n]+?)\)?\s*(?:#|$)",
    re.MULTILINE,
)


def _doc_imports() -> dict[tuple[str, str], set[str]]:
    found: dict[tuple[str, str], set[str]] = {}
    for path in DOCS.rglob("*.md"):
        if "archive" in path.parts:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for match in IMPORT_RE.finditer(text):
            for raw in match.group(2).replace("\n", ",").split(","):
                name = raw.strip().split(" as ")[0]
                if name:
                    found.setdefault((match.group(1), name), set()).add(
                        path.name,
                    )
    return found


def test_doc_imports_resolve() -> None:
    missing = []
    for (module_name, name), files in sorted(_doc_imports().items()):
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as err:
            if err.name and not err.name.startswith("taskiq_flow"):
                continue  # optional extra (fastapi, nicegui...) not installed
            missing.append(f"{module_name} <- {sorted(files)}")
            continue
        if hasattr(module, name):
            continue
        try:
            importlib.import_module(f"{module_name}.{name}")
        except ImportError:
            missing.append(f"{module_name}.{name} <- {sorted(files)}")
    if missing:
        pytest.fail("Docs import names that do not exist:\n" + "\n".join(missing))
