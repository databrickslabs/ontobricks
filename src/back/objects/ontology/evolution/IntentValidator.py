"""Check a suggested intent against the parent version before anyone uses it."""

from __future__ import annotations

import re
from typing import Dict, List

from back.objects.ontology.evolution.Intent import Intent
from back.objects.ontology.evolution.OntologyIndex import OntologyIndex

FILTER_OPS = ("eq", "ne", "gt", "lt", "ge", "le")
_WORD = re.compile(r"[A-Za-z0-9']+")


class IntentValidator:
    """Split problems into *errors* (reject) and *notes* (pass on to coverage).

    A class the ontology does not have is a note: the question may really
    be about a missing concept, and coverage reports it as such. An
    unknown attribute on a known class, an unknown relationship in the path
    hint or an unknown operator is an error, because it can only be a
    misreading or an invention.
    """

    def __init__(self, index: OntologyIndex):
        self._index = index

    def check(self, intent: Intent) -> Dict[str, List[str]]:
        errors: List[str] = []
        notes: List[str] = []
        classes = self._index.classes
        if intent.output_class and intent.output_class not in classes:
            notes.append(f"class_not_in_ontology:{intent.output_class}")
        for flt in intent.filters:
            if flt.op not in FILTER_OPS:
                errors.append(f"unknown_operator:{flt.op}")
            if not str(flt.value).strip():
                errors.append(f"empty_value:{flt.cls}.{flt.attribute}")
            if flt.cls not in classes:
                notes.append(f"class_not_in_ontology:{flt.cls}")
            elif flt.attribute != "id" and not self._index.attribute(
                flt.cls, flt.attribute
            ):
                errors.append(f"unknown_attribute:{flt.cls}.{flt.attribute}")
        for name in intent.path_hint:
            if name not in self._index.relationships:
                errors.append(f"unknown_relationship:{name}")
        return {"errors": errors, "notes": sorted(set(notes))}

    def ambiguous_output(self, intent: Intent, question: str = "") -> str:
        """The phrase naming the output class that fits other classes as well; '' if none.

        "Which items are in order O1?" reads as order lines or as products:
        both classes match "items" and nothing in the question decides. A
        phrase that names the output class alone ("order lines") settles it.
        Classes used by a filter are not candidates, as in coverage.
        """
        out = intent.output_class
        if not out or out not in self._index.classes:
            return ""
        filter_classes = {f.cls for f in intent.filters}
        words = _WORD.findall(str(question or ""))
        phrases = list(intent.mentions) + [
            " ".join(words[i : i + n])
            for n in (1, 2, 3)
            for i in range(len(words) - n + 1)
        ]
        ambiguous = ""
        for phrase in phrases:
            hits = [
                c
                for c in self._index.resolve_mention(phrase)
                if c not in filter_classes
            ]
            if out not in hits:
                continue
            if len(hits) == 1:
                return ""
            ambiguous = ambiguous or phrase
        return ambiguous
