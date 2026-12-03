"""Check a suggested intent against the parent version before anyone uses it."""

from __future__ import annotations

import re
from typing import Dict, List

from back.objects.ontology.evolution.Intent import Intent
from back.objects.ontology.evolution.OntologyIndex import OntologyIndex, normalise

FILTER_OPS = ("eq", "ne", "gt", "lt", "ge", "le")
_WORD = re.compile(r"[A-Za-z0-9']+")
_REL_STOPS = frozenset({"has", "have", "with", "from", "that", "this", "into", "onto"})


def _stem_match(word_a: str, word_b: str) -> bool:
    if word_a == word_b:
        return True
    if len(word_a) < 4 or len(word_b) < 4:
        return False
    if word_a.startswith(word_b) or word_b.startswith(word_a):
        return True
    return len(word_a) >= 5 and len(word_b) >= 5 and word_a[:5] == word_b[:5]


def _strip_value_spans(tokens: List[str], filters) -> List[str]:
    """Remove the first contiguous occurrence of each filter's value tokens.

    Unlike global word removal, a value word that also appears as a genuine
    relationship verb ("Which items does Supply Co supply?") stays in place.
    """
    remaining = list(tokens)
    for flt in filters:
        span = normalise(str(flt.value)).split()
        if not span:
            continue
        n = len(span)
        for i in range(len(remaining) - n + 1):
            if remaining[i : i + n] == span:
                del remaining[i : i + n]
                break
    return remaining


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

    def _rel_disambiguates(
        self, hits: List[str], out: str, filter_classes: set[str], q_words: List[str]
    ) -> bool:
        """True when a direct relationship mentioned in the question singles out *out*."""
        if not filter_classes or not q_words:
            return False
        supported = []
        for cls in hits:
            for rel_name, _a, nxt in self._index.neighbours(cls):
                if nxt not in filter_classes:
                    continue
                rel = self._index.relationships.get(rel_name) or {}
                tokens = set(
                    normalise(rel_name).split()
                    + normalise(rel.get("label") or "").split()
                )
                tokens = {t for t in tokens if len(t) >= 4 and t not in _REL_STOPS}
                if any(_stem_match(t, qw) for t in tokens for qw in q_words):
                    supported.append(cls)
                    break
        return supported == [out]

    def ambiguous_output(self, intent: Intent, question: str = "") -> str:
        """The phrase naming the output class that fits other classes as well; '' if none.

        "Which items are in order O1?" reads as order lines or as products:
        both classes match "items" and nothing in the question decides. A
        phrase that names the output class alone ("order lines") settles it,
        as does a relationship verb in the question that matches a direct link
        to only one of the candidate classes ("vendor X supply" -> Product).
        Classes used by a filter are not candidates, as in coverage, and the
        words of a filter (its value, the noun naming its class) never count as
        a relationship verb: "Supplier Initech" must not match ``suppliedBy``.
        """
        out = intent.output_class
        if not out or out not in self._index.classes:
            return ""
        filter_classes = {f.cls for f in intent.filters}
        words = _WORD.findall(str(question or ""))
        # Words that belong to a filter (the value span itself, or the noun
        # naming its class: "Supplier Initech") are not relationship verbs.
        stripped = _strip_value_spans(normalise(question).split(), intent.filters)
        q_words = [
            w
            for w in stripped
            if len(w) >= 4 and not set(self._index.resolve_mention(w)) & filter_classes
        ]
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
            if len(hits) == 1 or self._rel_disambiguates(
                hits, out, filter_classes, q_words
            ):
                return ""
            ambiguous = ambiguous or phrase
        return ambiguous
