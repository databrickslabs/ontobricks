"""IF-THEN/SHACL/constraint validation extracted from :class:`Ontology`.

Fowler Extract Class. ``Ontology`` keeps one-line delegators.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Optional, Set

from back.core.w3c.shacl.constants import (
    IF_THEN_ACTION_ASSERT,
    IF_THEN_ACTION_RETRACT,
    IF_THEN_ACTIONS,
    QUALITY_CATEGORIES,
)

class Rules:
    """Validate IF-THEN, SPARQL, and SHACL shapes."""

    _IF_THEN_ATOM_RE = re.compile(r"(?:(\w+):)?([A-Za-z_]\w*)\s*\(([^)]*)\)")

    # Namespaces never checked against the ontology. ``swrlb`` is the builtin
    # prefix of rules saved before the rename (``builtin`` is canonical now).
    _IF_THEN_BUILTIN_PREFIXES = frozenset(
        {"builtin", "swrlb", "xsd", "rdf", "rdfs", "owl", "sqwrl"}
    )

    @staticmethod
    def validate_if_then_rule(rule: Dict[str, Any]) -> List[str]:
        """Validate an IF-THEN rule dict, return list of error strings (empty = valid)."""
        errors: List[str] = []
        if not rule.get("name"):
            errors.append("Rule name is required")
        if not rule.get("antecedent"):
            errors.append("Rule antecedent is required")
        if not rule.get("consequent"):
            errors.append("Rule consequent is required")
        action = rule.get("action") or IF_THEN_ACTION_ASSERT
        if action not in IF_THEN_ACTIONS:
            errors.append("Rule action must be 'assert' or 'retract'")
        elif action == IF_THEN_ACTION_RETRACT:
            errors.extend(Rules._retraction_errors(rule))
        return errors

    @staticmethod
    def _iter_atoms(text: str):
        """Yield ``(prefix, name, args)`` for each atom in an IF-THEN expression."""
        for m in Rules._IF_THEN_ATOM_RE.finditer(text or ""):
            prefix = (m.group(1) or "").lower()
            name = m.group(2)
            args = [a.strip() for a in m.group(3).split(",") if a.strip()]
            yield prefix, name, args

    @staticmethod
    def _retraction_errors(rule: Dict[str, Any]) -> List[str]:
        """Constraints on a retraction's THEN part.

        A retraction removes concrete triples, so each THEN atom must be one of
        three single-triple forms whose variables the IF part binds:

        - a class membership ``Class(?x)`` (removes the ``rdf:type`` triple);
        - a relationship ``prop(?x, ?y)``;
        - an attribute value ``prop(?x, "value")``.

        Built-ins and negation have no single-triple meaning to remove.
        """
        errors: List[str] = []
        bound = {
            arg
            for _, _, args in Rules._iter_atoms(rule.get("antecedent", ""))
            for arg in args
            if arg.startswith("?")
        }
        for prefix, name, args in Rules._iter_atoms(rule.get("consequent", "")):
            if prefix or name.lower() == "not":
                errors.append("a retraction's THEN part cannot use built-ins or negation")
            elif len(args) not in (1, 2):
                errors.append(
                    f"a retraction can only remove a class membership or a "
                    f"property/attribute triple; '{name}' has {len(args)} arguments"
                )
            else:
                for arg in args:
                    if arg.startswith("?") and arg not in bound:
                        errors.append(
                            f"retraction variable '{arg}' must be bound by the IF conditions"
                        )
        return list(dict.fromkeys(errors))

    @staticmethod
    def if_then_reference_errors(
        rule: Dict[str, Any],
        class_names: Set[str],
        property_names: Set[str],
    ) -> List[str]:
        """Return errors for IF-THEN atoms referencing terms absent from the ontology.

        ``class_names`` / ``property_names`` are sets of lowercased local names.
        EVERY class and property atom — in both the antecedent AND the
        consequent — must already exist in the ontology. Inventing a new
        consequent class (e.g. a "derived subtype") is NOT allowed: a rule may
        only classify an instance into an existing ontology class. Namespaced
        builtins (``builtin:``, ``xsd:``…) are ignored.
        """

        errors: List[str] = []
        for part in ("antecedent", "consequent"):
            for prefix, name, args in Rules._iter_atoms(rule.get(part, "")):
                if prefix:
                    continue
                if len(args) <= 1:
                    if name.lower() not in class_names:
                        errors.append(f"{part} references unknown entity '{name}'")
                elif name.lower() not in property_names:
                    errors.append(
                        f"{part} references unknown relationship/property '{name}'"
                    )

        # Tautology gate: a rule whose consequent only restates atoms already
        # present in the antecedent infers nothing (e.g. "… → Invoice(?i)" when
        # "Invoice(?i)" is already in the IF). Reject it. Builtin/datatype atoms
        # (prefixed) are ignored — only ontology class/property atoms count.
        # A retraction is exempt: it removes exactly the triples its IF matches.
        def _norm(text: str):
            return {
                (name.lower(), tuple(args))
                for prefix, name, args in Rules._iter_atoms(text)
                if not prefix
            }

        retraction = (rule.get("action") or IF_THEN_ACTION_ASSERT) == IF_THEN_ACTION_RETRACT
        ant = _norm(rule.get("antecedent", ""))
        con = _norm(rule.get("consequent", ""))
        if not retraction and con and con.issubset(ant):
            errors.append(
                "consequent only repeats the antecedent and infers nothing new"
            )
        return errors

    # -- Entity business rules (IF-THEN rules referenced from a class) ---------

    @staticmethod
    def _if_then_class_atoms(rule: Dict[str, Any]):
        """Yield ``(name, variable)`` for every unprefixed unary atom of *rule*."""
        for part in ("antecedent", "consequent"):
            for m in Rules._IF_THEN_ATOM_RE.finditer(rule.get(part, "") or ""):
                if m.group(1):
                    continue
                args = [a.strip() for a in m.group(3).split(",") if a.strip()]
                if len(args) == 1:
                    yield m.group(2), args[0]

    @staticmethod
    def if_then_rule_classes(rule: Dict[str, Any]) -> Set[str]:
        """Lowercased local names of the classes an IF-THEN rule references."""
        return {name.lower() for name, _ in Rules._if_then_class_atoms(rule)}

    @staticmethod
    def class_lineage(classes: List[Dict[str, Any]], class_name: str) -> List[str]:
        """*class_name* followed by its ancestors, nearest first."""
        from back.objects.ontology.ClassModel import ClassModel

        return [class_name] + ClassModel.ancestor_names(classes, class_name)

    @staticmethod
    def rules_for_class(
        class_name: str,
        if_then_rules: List[Dict[str, Any]],
        classes: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """IF-THEN rules whose class atoms cite *class_name* or one of its ancestors."""
        lineage = {n.lower() for n in Rules.class_lineage(classes, class_name)}
        return [
            r
            for r in if_then_rules or []
            if isinstance(r, dict) and Rules.if_then_rule_classes(r) & lineage
        ]

    @staticmethod
    def if_then_focus_variables(
        rule: Dict[str, Any], class_names: List[str]
    ) -> List[str]:
        """Variables typed by one of *class_names* in *rule*, in atom order."""
        wanted = {n.lower() for n in class_names}
        out: List[str] = []
        for name, var in Rules._if_then_class_atoms(rule):
            if name.lower() in wanted and var.startswith("?") and var not in out:
                out.append(var)
        return out

    @staticmethod
    def rename_business_rule_refs(
        classes: List[Dict[str, Any]], old_name: str, new_name: str
    ) -> int:
        """Point every class ``business_rules`` entry named *old_name* to *new_name*."""
        if not old_name or old_name == new_name:
            return 0
        changed = 0
        for cls in classes or []:
            for ref in cls.get("business_rules") or []:
                if isinstance(ref, dict) and ref.get("name") == old_name:
                    ref["name"] = new_name
                    changed += 1
        return changed

    @staticmethod
    def drop_business_rule_refs(classes: List[Dict[str, Any]], name: str) -> int:
        """Remove every class ``business_rules`` entry named *name*."""
        changed = 0
        for cls in classes or []:
            refs = cls.get("business_rules") or []
            kept = [r for r in refs if not (isinstance(r, dict) and r.get("name") == name)]
            if len(kept) != len(refs):
                changed += len(refs) - len(kept)
                cls["business_rules"] = kept
        return changed

    @staticmethod
    def _ref_local_name(term: str):
        """Return ``(checkable, local_name)`` for a SPARQL/CURIE term.

        ``checkable`` is False for variables, literals, full URIs and terms in a
        builtin namespace (``rdf:``, ``owl:``…) — those are never ontology terms.
        """
        t = (term or "").strip()
        if not t or t.startswith("?") or t == "a":
            return False, ""
        if t[0] in "\"'+-" or t[0].isdigit():
            return False, ""
        if t.startswith("<") and t.endswith(">"):
            return False, ""
        if ":" in t and not t.lower().startswith("http"):
            prefix, local = t.split(":", 1)
            if prefix.lower() in Rules._IF_THEN_BUILTIN_PREFIXES:
                return False, ""
            return True, local
        return True, t

    @staticmethod
    def _sparql_pattern_parts(query: str) -> List[str]:
        """The triple-pattern blocks of a SPARQL rule: CONSTRUCT head + WHERE, or DELETE template + WHERE."""
        from back.core.reasoning.constants import (
            CONSTRUCT_RE,
            REMOVAL_TEMPLATE_RE,
            REMOVAL_WHERE_RE,
        )
        from back.core.reasoning.rules.rule_kind import RULE_KIND_REMOVAL, sparql_rule_kind

        if sparql_rule_kind(query) == RULE_KIND_REMOVAL:
            return [
                m.group(1)
                for m in (REMOVAL_TEMPLATE_RE.search(query), REMOVAL_WHERE_RE.search(query))
                if m
            ]
        m = CONSTRUCT_RE.search(query)
        return [m.group(1), m.group(2)] if m else []

    @staticmethod
    def sparql_reference_errors(
        rule: Dict[str, Any], class_names: Set[str], property_names: Set[str]
    ) -> List[str]:
        """Flag a SPARQL rule referencing unknown terms.

        For a CONSTRUCT rule, both the CONSTRUCT head and the WHERE pattern are
        checked: predicates must be known properties and ``a``/``rdf:type``
        objects must be known classes. No new (invented) class may be asserted
        in the CONSTRUCT head. A removal rule is checked the same way on its
        DELETE template and its WHERE body.
        """
        from back.core.reasoning.constants import TRIPLE_PATTERN_RE

        errors: List[str] = []
        parts = Rules._sparql_pattern_parts(rule.get("query", "") or "")
        if not parts:
            return errors  # structural validator already reports a bad shape
        for part in parts:  # CONSTRUCT head then WHERE, or DELETE template then WHERE
            for _s, p, o in TRIPLE_PATTERN_RE.findall(part):
                is_type = p == "a" or p.lower() == "rdf:type"
                if is_type:
                    ok, local = Rules._ref_local_name(o)
                    if ok and local.lower() not in class_names:
                        errors.append(f"query references unknown entity '{local}'")
                else:
                    ok, local = Rules._ref_local_name(p)
                    if ok and local.lower() not in property_names:
                        errors.append(
                            f"query references unknown relationship/property '{local}'"
                        )
        return errors

    @staticmethod
    def rule_reference_errors(
        key: str,
        rule: Dict[str, Any],
        class_names: Set[str],
        property_names: Set[str],
    ) -> List[str]:
        """Dispatch existence validation for the IF-THEN / SPARQL rule-list types."""
        if key == "if_then_rules":
            return Rules.if_then_reference_errors(rule, class_names, property_names)
        if key == "sparql_rules":
            return Rules.sparql_reference_errors(rule, class_names, property_names)
        return []

    @staticmethod
    def virtual_class_names(classes: Iterable[Dict[str, Any]]) -> Set[str]:
        """Lowercased local names of the virtual (``reference``) classes.

        A virtual class is mapped in another context. Its attributes are read
        by the rules (see ``VirtualAttributes``), but the rules never write to
        it: no membership, attribute or retraction of either on a virtual entity.
        Relationships are the exception: they are stored in this context, so a
        rule may link or unlink a virtual entity like any other.
        """
        return {
            (c.get("name") or "").lower()
            for c in classes
            if c.get("reference") and c.get("name")
        }

    @staticmethod
    def virtual_write_errors(
        key: str,
        rule: Dict[str, Any],
        virtual_classes: Set[str],
        relationships: Iterable[str] = (),
    ) -> List[str]:
        """Reject a rule that would write to a virtual entity (empty = allowed).

        Only the written part is checked: the IF-THEN THEN part and the SPARQL
        CONSTRUCT / DELETE template. The IF conditions and the WHERE clause may
        read virtual attributes freely, and a *relationships* atom (lowercased
        names) is never a write to the entity. Variables are matched by their
        explicit class in the rule; the run-time guard blocks the untyped cases.
        """
        if not virtual_classes:
            return []
        if key == "if_then_rules":
            return Rules._if_then_write_errors(rule, virtual_classes, set(relationships))
        if key == "sparql_rules":
            return Rules._sparql_write_errors(rule, virtual_classes, set(relationships))
        return []

    @staticmethod
    def _write_message(target: str, virtual_class: str) -> str:
        return (
            f"'{target}' would change the virtual entity '{virtual_class}': a business "
            "rule may read its attributes but never write to it"
        )

    @staticmethod
    def _if_then_write_errors(
        rule: Dict[str, Any], virtual_classes: Set[str], relationships: Set[str]
    ) -> List[str]:
        typed: Dict[str, str] = {}
        for name, var in Rules._if_then_class_atoms(rule):
            if name.lower() in virtual_classes:
                typed[var] = name
        errors: List[str] = []
        for _prefix, name, args in Rules._iter_atoms(rule.get("consequent", "")):
            if len(args) == 1 and name.lower() in virtual_classes:
                errors.append(Rules._write_message(f"{name}({args[0]})", name))
                continue
            if len(args) == 2 and name.lower() in relationships:
                continue
            for arg in args:
                if arg in typed:
                    errors.append(Rules._write_message(f"{name}({', '.join(args)})", typed[arg]))
                    break
        return list(dict.fromkeys(errors))

    @staticmethod
    def _sparql_write_errors(
        rule: Dict[str, Any], virtual_classes: Set[str], relationships: Set[str]
    ) -> List[str]:
        from back.core.reasoning.constants import TRIPLE_PATTERN_RE

        parts = Rules._sparql_pattern_parts(rule.get("query", "") or "")
        if not parts:
            return []
        template = TRIPLE_PATTERN_RE.findall(parts[0])
        typed: Dict[str, str] = {}
        for part in parts:
            for s, p, o in TRIPLE_PATTERN_RE.findall(part):
                if p == "a" or p.lower() == "rdf:type":
                    ok, local = Rules._ref_local_name(o)
                    if ok and s.startswith("?") and local.lower() in virtual_classes:
                        typed[s] = local
        errors: List[str] = []
        for s, p, o in template:
            if p == "a" or p.lower() == "rdf:type":
                ok, local = Rules._ref_local_name(o)
                if ok and local.lower() in virtual_classes:
                    errors.append(Rules._write_message(f"{s} a {local}", local))
                    continue
            if Rules._ref_local_name(p)[1].lower() in relationships:
                continue
            for term in (s, o):
                if term in typed:
                    errors.append(Rules._write_message(f"{s} {p} {o}", typed[term]))
                    break
        return list(dict.fromkeys(errors))

    @staticmethod
    def validate_constraint(constraint: Dict[str, Any]) -> Optional[str]:
        """Validate constraint and return error message if invalid.

        Args:
            constraint: Constraint data

        Returns:
            str: Error message if invalid, None if valid
        """
        constraint_type = constraint.get("type")
        if not constraint_type:
            return "Constraint type is required"

        property_characteristics = [
            "functional",
            "inverseFunctional",
            "transitive",
            "symmetric",
            "asymmetric",
            "reflexive",
            "irreflexive",
        ]
        cardinality_constraints = [
            "minCardinality",
            "maxCardinality",
            "exactCardinality",
        ]
        value_constraints = [
            "valueCheck",
            "entityValueCheck",
            "entityLabelCheck",
            "attributeConstraint",
            "globalRule",
        ]

        if constraint_type in cardinality_constraints:
            if not constraint.get("property"):
                return "Relationship (property) is required for cardinality constraints"
            if constraint.get("cardinalityValue") is None:
                return "Cardinality value is required"
        elif constraint_type in value_constraints:
            if constraint_type != "globalRule" and not constraint.get("className"):
                return "Entity (className) is required for value constraints"
        elif constraint_type in property_characteristics:
            if not constraint.get("property"):
                return "Property is required for property characteristics"

        return None

    @staticmethod
    def validate_shape(shape: Dict[str, Any]) -> Optional[str]:
        """Validate a SHACL shape dict, return error message or None."""
        category = shape.get("category", "")
        if category not in QUALITY_CATEGORIES:
            return f"Invalid category '{category}'. Must be one of: {', '.join(QUALITY_CATEGORIES)}"

        shacl_type = shape.get("shacl_type", "")
        if not shacl_type:
            return "shacl_type is required"

        if shacl_type not in ("sh:sparql", "sh:closed"):
            if not shape.get("property_path") and not shape.get("property_uri"):
                return "A property path or URI is required for this constraint type"

        params = shape.get("parameters", {})
        if shacl_type in ("sh:minCount", "sh:maxCount"):
            for key in ("sh:minCount", "sh:maxCount"):
                if key in params:
                    try:
                        int(params[key])
                    except (ValueError, TypeError):
                        return f"{key} must be an integer"

        from back.core.w3c.shacl import ShapeConditions

        return ShapeConditions.validate(
            shape.get("conditions"),
            shape.get("condition_logic", "and"),
            category,
            shape.get("target_class_uri", ""),
        )

    @staticmethod
    def generate_shacl(shapes: list, base_uri: str = "") -> str:
        """Generate SHACL Turtle from shape dicts."""
        from back.core.w3c import SHACLService

        svc = SHACLService(base_uri=base_uri or "http://example.org/ontology#")
        return svc.generate_turtle(shapes, base_uri=base_uri or None)
