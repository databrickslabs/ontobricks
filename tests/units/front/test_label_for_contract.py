"""Contract test: every static <label for="..."> targets a labelable form element."""

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
TEMPLATES_DIR = REPO_ROOT / "src/front/templates"
STATIC_JS_DIR = REPO_ROOT / "src/front/static"

LABELABLE_TAGS = {"button", "input", "meter", "output", "progress", "select", "textarea"}
LABEL_FOR_RE = re.compile(r'<label\b[^>]*\bfor=["\']([^"\']+)["\']', re.I)
TAG_WITH_ID_RE = re.compile(r'<([a-zA-Z0-9-]+)\b[^>]*\bid=["\']([^"\']+)["\'][^>]*>', re.I)
ID_RE = re.compile(r'\bid=["\']([^"\']+)["\']')

pytestmark = pytest.mark.unit


def test_all_template_label_for_targets_exist_and_are_labelable():
    """Prevent Chrome DevTools 'Incorrect use of <label for=FORM_ELEMENT>' issues."""
    ids_to_tags: dict[str, set[str]] = {}
    for tpl in TEMPLATES_DIR.rglob("*.html"):
        text = tpl.read_text(encoding="utf-8")
        for match in TAG_WITH_ID_RE.finditer(text):
            tag = match.group(1).lower()
            elem_id = match.group(2)
            ids_to_tags.setdefault(elem_id, set()).add(tag)

    js_ids: set[str] = set()
    for js_file in STATIC_JS_DIR.rglob("*.js"):
        text = js_file.read_text(encoding="utf-8", errors="ignore")
        for match in ID_RE.finditer(text):
            js_ids.add(match.group(1))

    violations: list[str] = []
    for tpl in sorted(TEMPLATES_DIR.rglob("*.html")):
        text = tpl.read_text(encoding="utf-8")
        for match in LABEL_FOR_RE.finditer(text):
            target = match.group(1)
            if "{{" in target or "{%" in target:
                continue
            line = text[: match.start()].count("\n") + 1
            rel = tpl.relative_to(REPO_ROOT)
            tags = ids_to_tags.get(target)
            if not tags:
                if target not in js_ids:
                    violations.append(f"{rel}:{line} for={target!r} (missing target)")
            elif not (tags & LABELABLE_TAGS):
                violations.append(
                    f"{rel}:{line} for={target!r} (non-form target: {sorted(tags)})"
                )

    assert not violations, "Invalid <label for=...> attributes:\n" + "\n".join(violations)
