"""Flat-triple SQL backend for the SHACL rule layer.

Translates IF/THEN rules (IF-THEN-style syntax) into SQL on the flat
``(subject, predicate, object)`` table for inference, materialisation, and
violation detection. This is the shared SQL backend behind SHACL-AF rules
(``ShaclRuleSqlTranslator`` delegates here); it carries the full built-in,
negation, multi-hop, focus, and limit logic, guaranteeing capability parity.
"""

from typing import Dict, List, Optional

from back.core.helpers import SQL_DIALECT_SPARK, sql_escape
from back.core.logging import get_logger
from back.core.reasoning.constants import RDF_TYPE
from back.core.reasoning.shacl_rules.RuleAtomPartition import RuleAtomPartition
from back.core.reasoning.shacl_rules.RuleBuiltinRegistry import RuleBuiltinRegistry
from back.core.reasoning.shacl_rules.RuleExpressionParser import RuleExpressionParser
from back.core.reasoning.virtual_guard import not_virtual_sql

logger = get_logger(__name__)


def _literal_object_sql(token: str, dialect: str = SQL_DIALECT_SPARK) -> Optional[str]:
    """SQL literal for a consequent object that is a literal constant.

    A set-attribute consequent (e.g. ``priority(?x, "high")``) carries a
    literal in the object position.  Returns the SQL literal, or ``None`` when
    *token* is a variable (``?z``) — i.e. an unbound relationship object — so
    the caller keeps its ``''`` fallback.

    Flat-table ``object`` is text (Spark string / Postgres ``text``).  Bare
    numeric tokens must therefore be emitted as quoted string literals
    (``'100'``), not untyped integers — otherwise Postgres rejects
    ``object = 100`` with ``operator does not exist: text = integer``.
    Built-in comparisons still use :meth:`RuleBuiltinRegistry.literal_sql`
    (unquoted) via ``_resolve_arg``.
    """
    if not token or token.startswith("?"):
        return None
    sql = RuleBuiltinRegistry.literal_sql(token, dialect=dialect)
    # Quote bare numerics for the text object column.
    if sql and not (sql.startswith("'") and sql.endswith("'")):
        return f"'{sql}'"
    return sql


def _has_literal_assignment(cons_atoms: List[Dict]) -> bool:
    """True if any consequent atom sets a data property to a literal.

    Such a set-attribute can be realised from the class anchor alone, so a
    rule carrying one is valid even with no property atoms in the antecedent.
    """
    return any(
        a.get("arity") == 2 and _literal_object_sql(a["args"][1]) is not None
        for a in cons_atoms
    )


def _consequent_inference_selects(
    escape, table, cons_atoms, var_bindings, from_part, join_parts,
    where_parts, ref, next_alias, base_uri, uri_map, retract: bool = False,
    dialect: str = SQL_DIALECT_SPARK,
) -> List[str]:
    """Render each consequent atom as an inference ``SELECT`` (UNION ALL'd).

    Handles class assertions (``rdf:type``), relationships (bound or dangling
    object), and set-attribute literals.  De-dup is exact (s, p, o) for valued
    objects so a set-attribute fires on a changed value and no-ops otherwise.

    ``retract=True`` renders the removal form: each SELECT keeps the triples
    that *already exist* (``EXISTS``) rather than the ones still missing
    (``NOT EXISTS``), because those are the triples a removal hides.
    """
    joins = "\n".join(join_parts)
    where = " AND ".join(where_parts)
    guard = "EXISTS" if retract else "NOT EXISTS"
    selects: List[str] = []
    for atom in cons_atoms:
        c_uri = escape(RuleExpressionParser.resolve_uri(atom["name"], base_uri, uri_map))
        c_alias = next_alias()
        if atom["arity"] == 1:
            var = atom["args"][0]
            if var not in var_bindings:
                continue
            not_exists = (
                f"{guard} (SELECT 1 FROM {table} {c_alias} "
                f"WHERE {c_alias}.predicate = '{RDF_TYPE}' "
                f"AND {c_alias}.object = '{c_uri}' "
                f"AND {c_alias}.subject = {ref(var)})"
            )
            selects.append(
                f"SELECT DISTINCT {ref(var)} AS subject, "
                f"'{RDF_TYPE}' AS predicate, '{c_uri}' AS object\n"
                f"FROM {from_part}\n{joins}\n"
                f"WHERE {where}\n  AND {not_exists}"
            )
        elif atom["arity"] == 2:
            var_s, var_o = atom["args"][0], atom["args"][1]
            if var_s not in var_bindings:
                continue
            literal_obj = _literal_object_sql(var_o, dialect=dialect)
            if var_o in var_bindings:
                obj_expr = ref(var_o)
            elif literal_obj is not None:
                obj_expr = literal_obj
            else:
                obj_expr = "''"
            # A removal needs a concrete triple: a dangling object (not bound
            # by the IF part) would match every value of the property.
            if retract and var_o not in var_bindings and literal_obj is None:
                continue
            not_exists = (
                f"{guard} (SELECT 1 FROM {table} {c_alias} "
                f"WHERE {c_alias}.predicate = '{c_uri}' "
                f"AND {c_alias}.subject = {ref(var_s)}"
            )
            if var_o in var_bindings or literal_obj is not None:
                not_exists += f" AND {c_alias}.object = {obj_expr}"
            not_exists += ")"
            selects.append(
                f"SELECT DISTINCT {ref(var_s)} AS subject, "
                f"'{c_uri}' AS predicate, {obj_expr} AS object\n"
                f"FROM {from_part}\n{joins}\n"
                f"WHERE {where}\n  AND {not_exists}"
            )
    return selects


def _virtual_guard_filters(cons_atoms, var_bindings, ref, params) -> List[str]:
    """A consequent never writes a virtual entity: drop rows where a bound variable is one.

    Covers the variables the rule does not type (the authoring check cannot see
    them). Literal arguments are not bound variables and are skipped, and so are
    the arguments of a relationship atom, which is stored in this context. The IRI
    prefixes and relationship names come from ``params``.
    """
    prefixes = params.get("virtual_prefixes") or []
    if not prefixes:
        return []
    links = params.get("relationship_names") or ()
    variables = sorted(
        {
            arg
            for atom in cons_atoms
            if not (atom["arity"] == 2 and atom["name"].lower() in links)
            for arg in atom["args"]
            if arg in var_bindings
        }
    )
    return [not_virtual_sql(ref(var), prefixes) for var in variables]


def _consequent_materialize_stmts(
    escape, table, cons_atoms, var_bindings, from_part, join_parts,
    where_parts, ref, next_alias, base_uri, uri_map,
    dialect: str = SQL_DIALECT_SPARK,
) -> List[str]:
    """Render each consequent atom as materialisation statement(s).

    Class / relationship atoms become a guarded ``INSERT``.  A set-attribute
    literal becomes ``DELETE`` (existing value for the subject + predicate)
    followed by ``INSERT`` — the replace semantics that make it a true update.
    """
    joins = "\n".join(join_parts)
    where = " AND ".join(where_parts)
    stmts: List[str] = []
    for atom in cons_atoms:
        c_uri = escape(RuleExpressionParser.resolve_uri(atom["name"], base_uri, uri_map))
        c_alias = next_alias()
        if atom["arity"] == 1:
            var = atom["args"][0]
            if var not in var_bindings:
                continue
            not_exists = (
                f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                f"WHERE {c_alias}.predicate = '{RDF_TYPE}' "
                f"AND {c_alias}.object = '{c_uri}' "
                f"AND {c_alias}.subject = {ref(var)})"
            )
            stmts.append(
                f"INSERT INTO {table} (subject, predicate, object)\n"
                f"SELECT DISTINCT {ref(var)}, '{RDF_TYPE}', '{c_uri}'\n"
                f"FROM {from_part}\n{joins}\n"
                f"WHERE {where}\n  AND {not_exists}"
            )
        elif atom["arity"] == 2:
            var_s, var_o = atom["args"][0], atom["args"][1]
            if var_s not in var_bindings:
                continue
            literal_obj = _literal_object_sql(var_o, dialect=dialect)
            if literal_obj is not None and var_o not in var_bindings:
                subject_select = (
                    f"SELECT DISTINCT {ref(var_s)}\n"
                    f"FROM {from_part}\n{joins}\n"
                    f"WHERE {where}"
                )
                stmts.append(
                    f"DELETE FROM {table}\n"
                    f"WHERE predicate = '{c_uri}'\n"
                    f"  AND subject IN (\n{subject_select}\n  )"
                )
                stmts.append(
                    f"INSERT INTO {table} (subject, predicate, object)\n"
                    f"SELECT DISTINCT {ref(var_s)}, '{c_uri}', {literal_obj}\n"
                    f"FROM {from_part}\n{joins}\n"
                    f"WHERE {where}"
                )
                continue
            not_exists = (
                f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                f"WHERE {c_alias}.predicate = '{c_uri}' "
                f"AND {c_alias}.subject = {ref(var_s)}"
            )
            if var_o in var_bindings:
                not_exists += f" AND {c_alias}.object = {ref(var_o)}"
            not_exists += ")"
            obj_expr = ref(var_o) if var_o in var_bindings else "''"
            stmts.append(
                f"INSERT INTO {table} (subject, predicate, object)\n"
                f"SELECT DISTINCT {ref(var_s)}, '{c_uri}', {obj_expr}\n"
                f"FROM {from_part}\n{joins}\n"
                f"WHERE {where}\n  AND {not_exists}"
            )
    return stmts


class ShaclFlatSqlBackend:
    """Build SQL from IF/THEN rules for the flat triple-store table."""

    _escape = staticmethod(sql_escape)

    def __init__(self, dialect: str = SQL_DIALECT_SPARK) -> None:
        self._dialect = dialect or SQL_DIALECT_SPARK

    @staticmethod
    def _resolve_arg(
        token: str,
        var_bindings: Dict[str, tuple],
        dialect: str = SQL_DIALECT_SPARK,
    ) -> str:
        """Resolve an IF-THEN argument to a SQL expression.

        Variables (``?x``) are resolved via *var_bindings*.  Literals are
        converted to SQL literal syntax.
        """
        if not RuleBuiltinRegistry.is_literal(token):
            stripped = token.lstrip("?")
            if stripped in var_bindings or token in var_bindings:
                key = token if token in var_bindings else stripped
                a, c = var_bindings[key]
                return f"{a}.{c}"
            return f"'{stripped}'"
        return RuleBuiltinRegistry.literal_sql(token, dialect=dialect)

    @staticmethod
    def _build_builtin_filters(
        builtin_atoms: List[Dict],
        var_bindings: Dict[str, tuple],
        dialect: str = SQL_DIALECT_SPARK,
    ) -> List[str]:
        filters: List[str] = []
        for atom in builtin_atoms:
            bi = RuleBuiltinRegistry.get(atom["name"])
            if bi is None:
                continue
            resolved = [
                ShaclFlatSqlBackend._resolve_arg(a, var_bindings, dialect=dialect)
                for a in atom["args"]
            ]
            template = RuleBuiltinRegistry.sql_template_for(bi, dialect)
            if bi.category == "comparison" and bi.arity == 2:
                expr = template.format(*resolved[:2])
                filters.append(expr)
            elif bi.category == "string" and bi.arity == 2:
                expr = template.format(*resolved[:2])
                filters.append(expr)
            elif bi.category == "math" and bi.arity == 3:
                expr = template.format(*resolved[:2])
                result_ref = ShaclFlatSqlBackend._resolve_arg(
                    atom["args"][2],
                    var_bindings,
                    dialect=dialect,
                )
                filters.append(f"{result_ref} = ({expr})")
            elif bi.category == "date" and bi.arity == 2:
                expr = template.format(*resolved[:2])
                filters.append(expr)
            elif bi.arity <= len(resolved):
                expr = template.format(*resolved[: bi.arity])
                filters.append(expr)
        return filters

    def _filters(self, builtin_atoms: List[Dict], var_bindings: Dict[str, tuple]) -> List[str]:
        return self._build_builtin_filters(
            builtin_atoms, var_bindings, dialect=self._dialect
        )

    def _rule_filters(
        self,
        part: RuleAtomPartition,
        table: str,
        var_bindings: Dict[str, tuple],
        base_uri: str,
        uri_map: Dict,
        alias_factory,
    ) -> List[str]:
        """WHERE filters for an antecedent: builtins plus ``NOT EXISTS`` for negated atoms."""
        filters = self._filters(part.builtin_atoms, var_bindings)
        filters.extend(
            ShaclFlatSqlBackend._build_negated_atoms(
                part.negated_atoms, table, var_bindings, base_uri, uri_map, alias_factory
            )
        )
        return filters

    @staticmethod
    def _build_focus_filter(focus: Optional[Dict], var_bindings: Dict[str, tuple]):
        """Restrict a rule to one entity: ``{"vars": [...], "uri": "..."}``.

        Returns ``None`` when no focus is requested, ``False`` when none of
        the focus variables is bound (the rule cannot involve the entity),
        otherwise an ``OR`` predicate over the bound focus variables.
        """
        if not focus or not focus.get("uri"):
            return None
        bound = [v for v in focus.get("vars") or [] if v in var_bindings]
        if not bound:
            return False
        uri = ShaclFlatSqlBackend._escape(str(focus["uri"]))
        conds = []
        for var in bound:
            a, c = var_bindings[var]
            conds.append(f"{a}.{c} = '{uri}'")
        return "(" + " OR ".join(conds) + ")"

    @staticmethod
    def _build_negated_atoms(
        negated_atoms: List[Dict],
        table: str,
        var_bindings: Dict[str, tuple],
        base_uri: str,
        uri_map: Dict,
        alias_factory,
    ) -> List[str]:
        parts: List[str] = []
        for atom in negated_atoms:
            if atom.get("builtin"):
                continue
            uri = ShaclFlatSqlBackend._escape(
                RuleExpressionParser.resolve_uri(atom["name"], base_uri, uri_map),
            )
            alias = alias_factory()
            if atom["arity"] == 1:
                var = atom["args"][0]
                if var not in var_bindings:
                    continue
                a, c = var_bindings[var]
                parts.append(
                    f"NOT EXISTS (SELECT 1 FROM {table} {alias} "
                    f"WHERE {alias}.predicate = '{RDF_TYPE}' "
                    f"AND {alias}.object = '{uri}' "
                    f"AND {alias}.subject = {a}.{c})"
                )
            elif atom["arity"] == 2:
                var_s, var_o = atom["args"][0], atom["args"][1]
                if var_s not in var_bindings:
                    continue
                sa, sc = var_bindings[var_s]
                if var_o in var_bindings:
                    oa, oc = var_bindings[var_o]
                    parts.append(
                        f"NOT EXISTS (SELECT 1 FROM {table} {alias} "
                        f"WHERE {alias}.predicate = '{uri}' "
                        f"AND {alias}.subject = {sa}.{sc} "
                        f"AND {alias}.object = {oa}.{oc})"
                    )
                else:
                    parts.append(
                        f"NOT EXISTS (SELECT 1 FROM {table} {alias} "
                        f"WHERE {alias}.predicate = '{uri}' "
                        f"AND {alias}.subject = {sa}.{sc})"
                    )
        return parts

    def build_violation_sql(self, table: str, params: Dict) -> Optional[str]:
        """Build SQL that finds subjects violating an IF-THEN rule.

        The violation subject is determined from the consequent (first
        property-atom subject, or first class-atom variable).  When
        antecedent variables are not connected through property atoms,
        their type constraints are folded into the NOT EXISTS sub-query
        instead of creating a Cartesian product in the main query.

        Supports built-in filter atoms (comparison, math, string, date)
        and negated antecedent atoms (closed-world assumption).
        """
        base_uri = params.get("base_uri", "")
        uri_map = params.get("uri_map") or {}

        part = RuleExpressionParser.partition_rule_atoms(params)
        if part is None:
            return None
        class_atoms = part.class_atoms
        prop_atoms = part.prop_atoms
        builtin_atoms = part.builtin_atoms
        negated_atoms = part.negated_atoms
        cons_atoms = part.consequent_atoms

        var_class: Dict[str, str] = {}
        for a in class_atoms:
            var_class[a["args"][0]] = self._escape(
                RuleExpressionParser.resolve_uri(a["name"], base_uri, uri_map),
            )

        violation_var = RuleExpressionParser.determine_violation_subject(cons_atoms, class_atoms)
        if not violation_var or violation_var not in var_class:
            return None

        connected = RuleExpressionParser.find_connected_vars(violation_var, prop_atoms)

        alias_counter = 0
        var_bindings: Dict[str, tuple] = {}

        def _next():
            nonlocal alias_counter
            alias_counter += 1
            return f"a{alias_counter}"

        def _ref(var):
            a, c = var_bindings[var]
            return f"{a}.{c}"

        a_prim = _next()
        from_part = f"{table} {a_prim}"
        where_parts = [
            f"{a_prim}.predicate = '{RDF_TYPE}'",
            f"{a_prim}.object = '{var_class[violation_var]}'",
        ]
        var_bindings[violation_var] = (a_prim, "subject")

        join_parts: List[str] = []
        left_join_parts: List[str] = []
        null_checks: List[str] = []

        connected_props = RuleExpressionParser.order_connected_props(
            violation_var,
            [
                p
                for p in prop_atoms
                if p["args"][0] in connected and p["args"][1] in connected
            ],
        )

        for idx, prop in enumerate(connected_props):
            p_uri = self._escape(
                RuleExpressionParser.resolve_uri(prop["name"], base_uri, uri_map),
            )
            subj_var = prop["args"][0]
            obj_var = prop["args"][1]
            a_prop = _next()
            left = idx > 0
            kind = "LEFT JOIN" if left else "JOIN"

            on_clause = f"{a_prop}.predicate = '{p_uri}'"
            if subj_var in var_bindings:
                on_clause += f" AND {a_prop}.subject = {_ref(subj_var)}"
            elif obj_var in var_bindings:
                on_clause += f" AND {a_prop}.object = {_ref(obj_var)}"

            clause = f"{kind} {table} {a_prop} ON {on_clause}"
            if left:
                left_join_parts.append(clause)
                null_checks.append(f"{a_prop}.subject IS NULL")
            else:
                join_parts.append(clause)

            new_var = obj_var if subj_var in var_bindings else subj_var
            if new_var not in var_bindings:
                col = "object" if new_var == obj_var else "subject"
                if new_var in var_class:
                    a_cls = _next()
                    cls_clause = (
                        f"{kind} {table} {a_cls} "
                        f"ON {a_cls}.predicate = '{RDF_TYPE}' "
                        f"AND {a_cls}.object = '{var_class[new_var]}' "
                        f"AND {a_cls}.subject = {a_prop}.{col}"
                    )
                    if left:
                        left_join_parts.append(cls_clause)
                    else:
                        join_parts.append(cls_clause)
                    var_bindings[new_var] = (a_cls, "subject")
                else:
                    var_bindings[new_var] = (a_prop, col)

        # -- Built-in filter atoms (Phase 1) ----------------------------------
        builtin_filters = self._filters(builtin_atoms, var_bindings)
        if builtin_filters:
            where_parts.extend(builtin_filters)

        # -- Negated antecedent atoms (Phase 3: closed-world) ----------------
        negated_sql = ShaclFlatSqlBackend._build_negated_atoms(
            negated_atoms,
            table,
            var_bindings,
            base_uri,
            uri_map,
            _next,
        )
        if negated_sql:
            where_parts.extend(negated_sql)

        disconnected_class_uris: Dict[str, str] = {}
        for ca in class_atoms:
            var = ca["args"][0]
            if var not in connected:
                disconnected_class_uris[var] = var_class[var]

        not_exists_parts: List[str] = []
        for atom in cons_atoms:
            c_uri = self._escape(
                RuleExpressionParser.resolve_uri(atom["name"], base_uri, uri_map),
            )
            c_alias = _next()

            if atom["arity"] == 1:
                var = atom["args"][0]
                if var not in var_bindings:
                    continue
                not_exists_parts.append(
                    f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                    f"WHERE {c_alias}.predicate = '{RDF_TYPE}' "
                    f"AND {c_alias}.object = '{c_uri}' "
                    f"AND {c_alias}.subject = {_ref(var)})"
                )
            elif atom["arity"] == 2:
                var_s, var_o = atom["args"][0], atom["args"][1]
                if var_s not in var_bindings:
                    continue
                if var_o in var_bindings:
                    cond = (
                        f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                        f"WHERE {c_alias}.predicate = '{c_uri}' "
                        f"AND {c_alias}.subject = {_ref(var_s)}"
                        f" AND {c_alias}.object = {_ref(var_o)})"
                    )
                elif var_o in disconnected_class_uris:
                    c_alias2 = _next()
                    cond = (
                        f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                        f"JOIN {table} {c_alias2} "
                        f"ON {c_alias2}.predicate = '{RDF_TYPE}' "
                        f"AND {c_alias2}.object = '{disconnected_class_uris[var_o]}' "
                        f"AND {c_alias2}.subject = {c_alias}.object "
                        f"WHERE {c_alias}.predicate = '{c_uri}' "
                        f"AND {c_alias}.subject = {_ref(var_s)})"
                    )
                else:
                    cond = (
                        f"NOT EXISTS (SELECT 1 FROM {table} {c_alias} "
                        f"WHERE {c_alias}.predicate = '{c_uri}' "
                        f"AND {c_alias}.subject = {_ref(var_s)})"
                    )
                not_exists_parts.append(cond)

        if not not_exists_parts and not null_checks:
            return None

        violation_cond = " OR ".join(null_checks + not_exists_parts)
        lines = [f"SELECT DISTINCT {_ref(violation_var)} AS s"]
        lines.append(f"FROM {from_part}")
        lines.extend(join_parts)
        lines.extend(left_join_parts)
        lines.append(f"WHERE {' AND '.join(where_parts)}")
        lines.append(f"  AND ({violation_cond})")

        sql = "\n".join(lines)
        logger.debug(
            "SHACL rule SQL [%s -> %s]:\n%s",
            params.get("antecedent", ""),
            params.get("consequent", ""),
            sql,
        )
        return sql

    def build_antecedent_count_sql(self, table: str, params: Dict) -> Optional[str]:
        """Build SQL that counts entities matching the antecedent.

        Returns a query with a single ``cnt`` column — the number of
        distinct subjects that satisfy the antecedent conditions
        (ignoring the consequent).  This is the denominator for
        computing the pass rate of an IF-THEN rule used as a DQ indicator.
        """
        antecedent = params.get("antecedent", "")
        consequent = params.get("consequent", "")
        base_uri = params.get("base_uri", "")
        uri_map = params.get("uri_map") or {}

        ante_atoms = RuleExpressionParser.parse_atoms(antecedent)
        cons_atoms = RuleExpressionParser.parse_atoms(consequent)
        if not ante_atoms or not cons_atoms:
            return None

        class_atoms = [
            a
            for a in ante_atoms
            if a["arity"] == 1 and not a.get("builtin") and not a.get("negated")
        ]
        prop_atoms = [
            a
            for a in ante_atoms
            if a["arity"] == 2 and not a.get("builtin") and not a.get("negated")
        ]
        builtin_atoms = [
            a for a in ante_atoms if a.get("builtin") and not a.get("negated")
        ]
        negated_atoms = [a for a in ante_atoms if a.get("negated")]
        if not class_atoms:
            return None

        var_class: Dict[str, str] = {}
        for a in class_atoms:
            var_class[a["args"][0]] = self._escape(
                RuleExpressionParser.resolve_uri(a["name"], base_uri, uri_map),
            )

        violation_var = RuleExpressionParser.determine_violation_subject(cons_atoms, class_atoms)
        if not violation_var or violation_var not in var_class:
            return None

        connected = RuleExpressionParser.find_connected_vars(violation_var, prop_atoms)

        alias_counter = 0
        var_bindings: Dict[str, tuple] = {}

        def _next():
            nonlocal alias_counter
            alias_counter += 1
            return f"a{alias_counter}"

        def _ref(var):
            a, c = var_bindings[var]
            return f"{a}.{c}"

        a_prim = _next()
        from_part = f"{table} {a_prim}"
        where_parts = [
            f"{a_prim}.predicate = '{RDF_TYPE}'",
            f"{a_prim}.object = '{var_class[violation_var]}'",
        ]
        var_bindings[violation_var] = (a_prim, "subject")

        join_parts: List[str] = []

        connected_props = RuleExpressionParser.order_connected_props(
            violation_var,
            [
                p
                for p in prop_atoms
                if p["args"][0] in connected and p["args"][1] in connected
            ],
        )

        for idx, prop in enumerate(connected_props):
            p_uri = self._escape(
                RuleExpressionParser.resolve_uri(prop["name"], base_uri, uri_map),
            )
            subj_var = prop["args"][0]
            obj_var = prop["args"][1]
            a_prop = _next()

            on_clause = f"{a_prop}.predicate = '{p_uri}'"
            if subj_var in var_bindings:
                on_clause += f" AND {a_prop}.subject = {_ref(subj_var)}"
            elif obj_var in var_bindings:
                on_clause += f" AND {a_prop}.object = {_ref(obj_var)}"

            join_parts.append(f"JOIN {table} {a_prop} ON {on_clause}")

            new_var = obj_var if subj_var in var_bindings else subj_var
            if new_var not in var_bindings:
                col = "object" if new_var == obj_var else "subject"
                if new_var in var_class:
                    a_cls = _next()
                    join_parts.append(
                        f"JOIN {table} {a_cls} "
                        f"ON {a_cls}.predicate = '{RDF_TYPE}' "
                        f"AND {a_cls}.object = '{var_class[new_var]}' "
                        f"AND {a_cls}.subject = {a_prop}.{col}"
                    )
                    var_bindings[new_var] = (a_cls, "subject")
                else:
                    var_bindings[new_var] = (a_prop, col)

        builtin_filters = self._filters(builtin_atoms, var_bindings)
        if builtin_filters:
            where_parts.extend(builtin_filters)

        negated_sql = ShaclFlatSqlBackend._build_negated_atoms(
            negated_atoms,
            table,
            var_bindings,
            base_uri,
            uri_map,
            _next,
        )
        if negated_sql:
            where_parts.extend(negated_sql)

        lines = [f"SELECT COUNT(DISTINCT {_ref(violation_var)}) AS cnt"]
        lines.append(f"FROM {from_part}")
        lines.extend(join_parts)
        lines.append(f"WHERE {' AND '.join(where_parts)}")

        return "\n".join(lines)

    def build_materialization_sql(self, table: str, params: Dict) -> Optional[str]:
        """Build INSERT SQL that materialises consequent triples.

        Finds rows where the antecedent matches AND the consequent is
        missing, then inserts the missing consequent triples.
        """
        base_uri = params.get("base_uri", "")
        uri_map = params.get("uri_map") or {}

        # Same partition as build_violation_sql (builtins and negated atoms
        # must not be joined as predicates).
        part = RuleExpressionParser.partition_rule_atoms(params)
        if part is None:
            return None
        class_atoms = part.class_atoms
        prop_atoms = part.prop_atoms
        cons_atoms = part.consequent_atoms

        var_class: Dict[str, str] = {}
        for a in class_atoms:
            var_class[a["args"][0]] = self._escape(
                RuleExpressionParser.resolve_uri(a["name"], base_uri, uri_map),
            )

        primary_var = class_atoms[0]["args"][0]
        primary_props = [p for p in prop_atoms if p["args"][0] == primary_var]
        # A set-attribute consequent (literal object) materialises from the
        # class anchor alone; a class consequent without props stays a no-op.
        if not primary_props and not _has_literal_assignment(cons_atoms):
            return None

        alias_counter = 0
        var_bindings: Dict[str, tuple] = {}

        def _next():
            nonlocal alias_counter
            alias_counter += 1
            return f"a{alias_counter}"

        def _ref(var):
            a, c = var_bindings[var]
            return f"{a}.{c}"

        a_prim = _next()
        from_part = f"{table} {a_prim}"
        where_parts = [
            f"{a_prim}.predicate = '{RDF_TYPE}'",
            f"{a_prim}.object = '{var_class.get(primary_var, '')}'",
        ]
        var_bindings[primary_var] = (a_prim, "subject")

        join_parts: List[str] = []

        for prop in primary_props:
            p_uri = self._escape(
                RuleExpressionParser.resolve_uri(prop["name"], base_uri, uri_map),
            )
            obj_var = prop["args"][1]
            a_prop = _next()
            join_parts.append(
                f"JOIN {table} {a_prop} "
                f"ON {a_prop}.predicate = '{p_uri}' "
                f"AND {a_prop}.subject = {_ref(primary_var)}"
            )
            if obj_var in var_class:
                a_cls = _next()
                join_parts.append(
                    f"JOIN {table} {a_cls} "
                    f"ON {a_cls}.predicate = '{RDF_TYPE}' "
                    f"AND {a_cls}.object = '{var_class[obj_var]}' "
                    f"AND {a_cls}.subject = {a_prop}.object"
                )
                var_bindings[obj_var] = (a_cls, "subject")
            else:
                var_bindings[obj_var] = (a_prop, "object")

        where_parts.extend(self._rule_filters(part, table, var_bindings, base_uri, uri_map, _next))

        where_parts.extend(_virtual_guard_filters(cons_atoms, var_bindings, _ref, params))
        stmts = _consequent_materialize_stmts(
            self._escape, table, cons_atoms, var_bindings, from_part,
            join_parts, where_parts, _ref, _next, base_uri, uri_map,
            dialect=self._dialect,
        )
        return ";\n".join(stmts) if stmts else None

    def build_inference_sql(self, table: str, params: Dict) -> Optional[str]:
        """Build SELECT SQL that returns inferred consequent triples.

        Uses the same antecedent binding as ``build_materialization_sql``
        but emits ``SELECT subject, predicate, object`` instead of
        ``INSERT INTO``.  Multiple consequent atoms are combined with
        ``UNION ALL``.
        """
        antecedent = params.get("antecedent", "")
        consequent = params.get("consequent", "")
        base_uri = params.get("base_uri", "")
        uri_map = params.get("uri_map") or {}

        part = RuleExpressionParser.partition_rule_atoms(params)
        if part is None:
            return None
        class_atoms = part.class_atoms
        prop_atoms = part.prop_atoms
        cons_atoms = part.consequent_atoms

        var_class: Dict[str, str] = {}
        for a in class_atoms:
            var_class[a["args"][0]] = self._escape(
                RuleExpressionParser.resolve_uri(a["name"], base_uri, uri_map),
            )

        primary_var = class_atoms[0]["args"][0]

        # Traverse ALL property atoms reachable from primary_var (BFS), not
        # only the direct ones.  This is necessary for chained rules such as
        # P(?x, ?y) ∧ Q(?y, ?z) → R(?x, ?z) where ?z is two hops away.
        connected = RuleExpressionParser.find_connected_vars(primary_var, prop_atoms)
        connected_props = RuleExpressionParser.order_connected_props(
            primary_var,
            [p for p in prop_atoms if p["args"][0] in connected and p["args"][1] in connected],
        )
        # A set-attribute consequent (literal object) can be realised from the
        # class anchor alone, so it is valid even with no property atoms.  A
        # class consequent without property atoms stays a classification no-op.
        if not connected_props and not _has_literal_assignment(cons_atoms):
            return None

        alias_counter = 0
        var_bindings: Dict[str, tuple] = {}

        def _next():
            nonlocal alias_counter
            alias_counter += 1
            return f"a{alias_counter}"

        def _ref(var):
            a, c = var_bindings[var]
            return f"{a}.{c}"

        a_prim = _next()
        from_part = f"{table} {a_prim}"
        where_parts = [
            f"{a_prim}.predicate = '{RDF_TYPE}'",
            f"{a_prim}.object = '{var_class.get(primary_var, '')}'",
        ]
        var_bindings[primary_var] = (a_prim, "subject")

        join_parts: List[str] = []

        for prop in connected_props:
            p_uri = self._escape(
                RuleExpressionParser.resolve_uri(prop["name"], base_uri, uri_map),
            )
            subj_var = prop["args"][0]
            obj_var = prop["args"][1]
            a_prop = _next()

            if subj_var in var_bindings:
                anchor = f"AND {a_prop}.subject = {_ref(subj_var)}"
                new_var, new_col = obj_var, "object"
            elif obj_var in var_bindings:
                anchor = f"AND {a_prop}.object = {_ref(obj_var)}"
                new_var, new_col = subj_var, "subject"
            else:
                continue  # not yet reachable — ordering should prevent this

            join_parts.append(
                f"JOIN {table} {a_prop} "
                f"ON {a_prop}.predicate = '{p_uri}' "
                f"{anchor}"
            )

            if new_var not in var_bindings:
                if new_var in var_class:
                    a_cls = _next()
                    join_parts.append(
                        f"JOIN {table} {a_cls} "
                        f"ON {a_cls}.predicate = '{RDF_TYPE}' "
                        f"AND {a_cls}.object = '{var_class[new_var]}' "
                        f"AND {a_cls}.subject = {a_prop}.{new_col}"
                    )
                    var_bindings[new_var] = (a_cls, "subject")
                else:
                    var_bindings[new_var] = (a_prop, new_col)

        where_parts.extend(self._rule_filters(part, table, var_bindings, base_uri, uri_map, _next))

        focus_filter = self._build_focus_filter(params.get("focus"), var_bindings)
        if focus_filter is False:
            return None
        where_parts.extend([focus_filter] if focus_filter else [])

        where_parts.extend(_virtual_guard_filters(cons_atoms, var_bindings, _ref, params))
        selects = _consequent_inference_selects(
            self._escape, table, cons_atoms, var_bindings, from_part,
            join_parts, where_parts, _ref, _next, base_uri, uri_map, bool(params.get("retract")), dialect=self._dialect,
        )
        if not selects:
            return None

        sql = "\nUNION ALL\n".join(selects)
        logger.debug("SHACL rule inference SQL [%s -> %s]:\n%s", antecedent, consequent, sql)
        return sql
