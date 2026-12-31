"""OWL ontology parser."""

import json
from rdflib import Graph, RDF, RDFS, OWL, BNode
from rdflib.namespace import PROV, SKOS
from typing import Any, Dict, List

from back.core.logging import get_logger
from back.core.errors import ValidationError
from back.core.w3c.owl.OntologyRdfExtras import OntologyRdfExtras
from shared.config.constants import DEFAULT_BASE_URI, ONTOBRICKS_NS

logger = get_logger(__name__)


def _normalize_datasets(raw: Any) -> List[Dict]:
    """Defer ClassModel so this module does not pull back.objects at import time."""
    from back.objects.ontology.ClassModel import ClassModel

    return ClassModel.normalize_datasets(raw)


def _if_then_rule_nodes(graph: Graph) -> Dict[Any, None]:
    """Subjects typed as IF-THEN rules, in document order.

    OWL files exported before the rename type their rules as ``SWRLRule``.
    """
    rule_classes = (ONTOBRICKS_NS.IfThenRule, ONTOBRICKS_NS["SWRLRule"])
    return dict.fromkeys(s for c in rule_classes for s in graph.subjects(RDF.type, c))


# Read in this order when a term has no ``rdfs:comment``.
_DEFINITION_PREDICATES = (SKOS.definition, PROV.definition, PROV.editorsDefinition)
# PROV-O terms without a definition of their own point at the term that has it.
_DEFINITION_LINKS = (PROV.sharesDefinitionWith, PROV.qualifiedForm)


def _description(graph: Graph, term: Any) -> tuple[str, str | None]:
    """``(text, language)`` of a term: its ``rdfs:comment``, else its published definition."""
    linked = [t for link in _DEFINITION_LINKS for t in graph.objects(term, link)]
    for subject, predicates in (
        (term, (RDFS.comment, *_DEFINITION_PREDICATES)),
        *((t, _DEFINITION_PREDICATES) for t in linked),
    ):
        for predicate in predicates:
            value = next(graph.objects(subject, predicate), None)
            if value is not None:
                return str(value), getattr(value, "language", None)
    return "", None


_OWL_TERMINATORS = (".", "]", ">", "}")


def _salvage_truncated_owl(owl_content: str) -> str:
    """Drop an incomplete trailing Turtle statement; leave JSON-LD untouched."""
    content_stripped = owl_content.strip()
    if not content_stripped or content_stripped[:1] in ("{", "["):
        return owl_content
    if any(content_stripped.endswith(t) for t in _OWL_TERMINATORS):
        return owl_content
    lines = content_stripped.split("\n")
    while lines and not (
        any(lines[-1].strip().endswith(t) for t in (".", "]", "}"))
        or lines[-1].strip() == ""
        or lines[-1].strip().startswith("#")
    ):
        lines.pop()
    if not lines:
        return owl_content
    logger.warning("Content appeared truncated, removed incomplete statements")
    return "\n".join(lines)


class OntologyParser:
    """Parse OWL ontologies to extract classes and properties."""

    def __init__(self, owl_content: str):
        """Initialize the parser with OWL content.

        Args:
            owl_content: OWL content (Turtle, RDF/XML, JSON-LD, etc.)
        """
        self.graph = Graph()
        owl_content = _salvage_truncated_owl(owl_content)

        from back.core.w3c.rdf_utils import parse_rdf_flexible

        try:
            self.graph = parse_rdf_flexible(
                owl_content, formats=("turtle", "xml", "json-ld")
            )
        except ValueError as e:
            raise ValidationError("Failed to parse OWL content", detail=str(e)) from e

    @staticmethod
    def _to_camel_case(name: str) -> str:
        """Convert a name with spaces/underscores/hyphens to camelCase or PascalCase.

        Preserves the case of the first character:
        - "Contract ID" → "ContractId" (PascalCase if starts uppercase)
        - "street address" → "streetAddress" (camelCase if starts lowercase)
        - "first_name" → "firstName"

        Args:
            name: Raw name that may contain spaces, underscores, or hyphens

        Returns:
            camelCase or PascalCase name
        """
        import re

        if not name:
            return name

        # Split by spaces, underscores, or hyphens
        words = re.split(r"[\s_-]+", name.strip())
        words = [w for w in words if w]  # Remove empty strings

        if not words:
            return name

        # If already a single word with no separators, return as-is
        if len(words) == 1:
            return words[0]

        # Check if PascalCase (first char uppercase) or camelCase
        is_pascal = words[0][0].isupper()

        if is_pascal:
            return "".join(w.capitalize() for w in words)
        else:
            return words[0].lower() + "".join(w.capitalize() for w in words[1:])

    def _extract_local_name(self, uri: str) -> str:
        """Extract the local name from a URI and ensure camelCase/PascalCase.

        Args:
            uri: Full URI like http://example.org/ontology#ClassName

        Returns:
            Local name in camelCase/PascalCase like ClassName
        """
        if not uri:
            return ""
        raw_name = uri.split("#")[-1].split("/")[-1]
        return self._to_camel_case(raw_name)

    def _get_group_class_uris(self) -> set:
        """Return the set of class URI strings that are marked as groups."""
        group_uris = set()
        for cls in self.graph.subjects(ONTOBRICKS_NS.isGroup, None):
            if isinstance(cls, BNode):
                continue
            for val in self.graph.objects(cls, ONTOBRICKS_NS.isGroup):
                if str(val).lower() == "true":
                    group_uris.add(str(cls))
                    break
        return group_uris

    def get_groups(self) -> List[Dict]:
        """Extract entity groups from the ontology.

        Groups are OWL classes annotated with ``ontobricks:isGroup true`` whose
        ``owl:equivalentClass`` points to an anonymous ``owl:unionOf`` list.

        Returns:
            List of group dicts with name, label, description, color, icon, members.
        """
        groups = []
        group_uris = self._get_group_class_uris()

        for group_uri_str in group_uris:
            group_ref = None
            for s in self.graph.subjects(RDF.type, OWL.Class):
                if not isinstance(s, BNode) and str(s) == group_uri_str:
                    group_ref = s
                    break
            if group_ref is None:
                continue

            name = self._extract_local_name(group_uri_str)

            label = None
            for lbl in self.graph.objects(group_ref, RDFS.label):
                label = str(lbl)
                break

            description = None
            for cmt in self.graph.objects(group_ref, RDFS.comment):
                description = str(cmt)
                break

            color = None
            for c in self.graph.objects(group_ref, ONTOBRICKS_NS.groupColor):
                color = str(c)
                break

            icon = None
            for i in self.graph.objects(group_ref, ONTOBRICKS_NS.icon):
                icon = str(i)
                break

            members = []
            for eq in self.graph.objects(group_ref, OWL.equivalentClass):
                for union_node in self.graph.objects(eq, OWL.unionOf):
                    member_uris = self._parse_rdf_list(union_node)
                    members = [self._extract_local_name(u) for u in member_uris]
                    break
                if members:
                    break

            groups.append(
                {
                    "name": name,
                    "label": label or name,
                    "description": description or "",
                    "color": color or "",
                    "icon": icon or "",
                    "members": members,
                }
            )

        return sorted(groups, key=lambda x: x["name"])

    def get_classes(self) -> List[Dict[str, str]]:
        """Extract all OWL classes from the ontology.

        Classes annotated with ``ontobricks:isGroup true`` are excluded (they
        are returned by :meth:`get_groups` instead).

        Returns:
            List of dicts with 'uri', 'name', 'label', 'comment', 'emoji', 'parent', 'group', 'dashboard', 'dashboardParams', 'bridges', 'datasets', 'dataset', 'dataProperties'
        """
        classes = []
        group_uris = self._get_group_class_uris()

        # Build a reverse lookup: class URI → group name
        class_to_group = {}
        for g_uri in group_uris:
            g_ref = None
            for s in self.graph.subjects(RDF.type, OWL.Class):
                if not isinstance(s, BNode) and str(s) == g_uri:
                    g_ref = s
                    break
            if g_ref is None:
                continue
            g_name = self._extract_local_name(g_uri)
            for eq in self.graph.objects(g_ref, OWL.equivalentClass):
                for union_node in self.graph.objects(eq, OWL.unionOf):
                    for member_uri in self._parse_rdf_list(union_node):
                        class_to_group[member_uri] = g_name
                    break

        # First, collect all DatatypeProperties with their domains
        # to reconstruct class attributes (dataProperties)
        domain_to_dataprops = self._build_domain_to_dataprops()

        for cls in self.graph.subjects(RDF.type, OWL.Class):
            # Skip blank nodes (anonymous classes like restrictions, unions, etc.)
            if isinstance(cls, BNode):
                continue

            uri = str(cls)

            # Skip group classes
            if uri in group_uris:
                continue

            name = self._extract_local_name(uri)

            # Get label
            label = None
            label_lang = None
            for lbl in self.graph.objects(cls, RDFS.label):
                label = str(lbl)
                label_lang = getattr(lbl, "language", None)
                break

            # Get synonyms (alternate labels) from the standard SKOS
            # altLabel vocabulary (task 4 review finding #4) — first-class
            # ontology data, not an OntoBricks custom property.
            alternate_labels = sorted(
                {str(alt) for alt in self.graph.objects(cls, SKOS.altLabel)}
            )

            # Get comment
            comment, comment_lang = _description(self.graph, cls)

            # Get emoji/icon from OntoBricks custom property
            emoji = None
            for icon_val in self.graph.objects(cls, ONTOBRICKS_NS.icon):
                emoji = str(icon_val)
                break

            # Get dashboard URL from OntoBricks custom property
            dashboard = None
            for dash in self.graph.objects(cls, ONTOBRICKS_NS.dashboard):
                dashboard = str(dash)
                break

            # Get dashboard parameters from OntoBricks custom property
            dashboard_params = {}
            for params in self.graph.objects(cls, ONTOBRICKS_NS.dashboardParams):
                try:
                    dashboard_params = json.loads(str(params))
                except (json.JSONDecodeError, ValueError):
                    pass
                break

            # Get cross-project bridges from OntoBricks custom property
            bridges = []
            for b in self.graph.objects(cls, ONTOBRICKS_NS.bridges):
                try:
                    bridges = json.loads(str(b))
                except (json.JSONDecodeError, ValueError):
                    pass
                break

            # Linked UC datasets (JSON array, or legacy singular object)
            datasets: List[Dict] = []
            for ds in self.graph.objects(cls, ONTOBRICKS_NS.dataset):
                try: datasets = _normalize_datasets(json.loads(str(ds)))
                except (json.JSONDecodeError, ValueError): pass
                break

            # Get linked Unity Catalog function actions from OntoBricks property
            actions = []
            for act in self.graph.objects(cls, ONTOBRICKS_NS.actions):
                try:
                    actions = json.loads(str(act))
                except (json.JSONDecodeError, ValueError):
                    pass
                break

            # Get referenced IF-THEN business rules from OntoBricks property
            business_rules = []
            for br in self.graph.objects(cls, ONTOBRICKS_NS.businessRules):
                try:
                    business_rules = json.loads(str(br))
                except (json.JSONDecodeError, ValueError):
                    pass
                break

            # Get virtual attribute declarations from OntoBricks property
            virtual_attributes = []
            for va in self.graph.objects(cls, ONTOBRICKS_NS.virtualAttributes):
                try:
                    virtual_attributes = json.loads(str(va))
                except (json.JSONDecodeError, ValueError):
                    pass
                break

            # Get parent class (subClassOf)
            parent = None
            parent_uri = ""
            for parent_cls in self.graph.objects(cls, RDFS.subClassOf):
                candidate_parent_uri = str(parent_cls)
                # Skip blank nodes and Thing
                if not isinstance(
                    parent_cls, BNode
                ) and not candidate_parent_uri.endswith("Thing"):
                    parent_uri = candidate_parent_uri
                    parent = self._extract_local_name(parent_uri)
                    break

            # Get direct dataProperties (attributes) for this class
            data_properties = domain_to_dataprops.get(uri, [])

            # Determine group membership
            group = class_to_group.get(uri, "")

            classes.append(
                {
                    "uri": uri,
                    "name": name,
                    "label": label or name,
                    "label_lang": label_lang,
                    "alternate_labels": alternate_labels,
                    "comment": comment,
                    "comment_lang": comment_lang,
                    "emoji": emoji or "",
                    "parent": parent or "",
                    "parent_uri": parent_uri,
                    "group": group,
                    "dashboard": dashboard or "",
                    "dashboardParams": dashboard_params,
                    "bridges": bridges,
                    "datasets": datasets,
                    "dataset": datasets[0] if datasets else None,
                    "actions": actions,
                    "business_rules": business_rules,
                    "virtualAttributes": virtual_attributes,
                    "dataProperties": data_properties,
                }
            )

        classes = self._propagate_inherited_properties(classes)
        return sorted(classes, key=lambda x: x["name"])

    def _build_domain_to_dataprops(self) -> Dict[str, List[Dict]]:
        """Map class URI → datatype properties declared via domain or restrictions."""
        domain_to_dataprops: Dict[str, List[Dict]] = {}

        for prop in self.graph.subjects(RDF.type, OWL.DatatypeProperty):
            if isinstance(prop, BNode):
                continue
            prop_uri = str(prop)

            prop_label = None
            for lbl in self.graph.objects(prop, RDFS.label):
                prop_label = str(lbl)
                break

            prop_local_name = self._extract_local_name(prop_uri)
            prop_entry = {
                "name": prop_local_name,
                "localName": prop_local_name,
                "label": prop_label or prop_local_name,
                "uri": prop_uri,
            }

            for domain in self.graph.objects(prop, RDFS.domain):
                if isinstance(domain, BNode):
                    continue
                self._append_dataprop_entry(
                    domain_to_dataprops, str(domain), prop_entry
                )

        for cls in self.graph.subjects(RDF.type, OWL.Class):
            if isinstance(cls, BNode):
                continue
            cls_uri = str(cls)
            for restriction in self._iter_class_restriction_nodes(cls):
                prop_uri = None
                for p in self.graph.objects(restriction, OWL.onProperty):
                    if isinstance(p, BNode):
                        continue
                    prop_uri = str(p)
                    break
                if not prop_uri:
                    continue
                if not self._is_datatype_property_uri(prop_uri):
                    continue

                prop_label = None
                for lbl in self.graph.objects(prop_uri, RDFS.label):
                    prop_label = str(lbl)
                    break
                prop_local_name = self._extract_local_name(prop_uri)
                self._append_dataprop_entry(
                    domain_to_dataprops,
                    cls_uri,
                    {
                        "name": prop_local_name,
                        "localName": prop_local_name,
                        "label": prop_label or prop_local_name,
                        "uri": prop_uri,
                    },
                )

        return domain_to_dataprops

    @staticmethod
    def _append_dataprop_entry(
        domain_to_dataprops: Dict[str, List[Dict]],
        domain_uri: str,
        prop_entry: Dict,
    ) -> None:
        existing = domain_to_dataprops.setdefault(domain_uri, [])
        if any(p.get("name") == prop_entry.get("name") for p in existing):
            return
        existing.append(prop_entry)

    def _is_datatype_property_uri(self, prop_uri: str) -> bool:
        from rdflib import URIRef

        prop_ref = URIRef(prop_uri)
        return (prop_ref, RDF.type, OWL.DatatypeProperty) in self.graph

    def _iter_class_restriction_nodes(self, cls) -> List:
        restrictions = []
        for sub in self.graph.objects(cls, RDFS.subClassOf):
            restrictions.extend(self._collect_restriction_nodes(sub))
        return restrictions

    def _collect_restriction_nodes(self, node) -> List:
        if isinstance(node, BNode):
            if (node, RDF.type, OWL.Restriction) in self.graph:
                return [node]
            for members in self.graph.objects(node, OWL.intersectionOf):
                collected = []
                for member in self._parse_rdf_list_nodes(members):
                    collected.extend(self._collect_restriction_nodes(member))
                return collected
            return []

        collected = []
        for sub in self.graph.objects(node, RDFS.subClassOf):
            collected.extend(self._collect_restriction_nodes(sub))
        return collected

    @staticmethod
    def _propagate_inherited_properties(classes: List[Dict]) -> List[Dict]:
        """Propagate dataProperties down the subClassOf hierarchy.

        For each class that declares a ``parent``, the parent's own and
        inherited ``dataProperties`` are appended (marked with
        ``inherited: true`` and ``inheritedFrom``).  Properties already
        declared directly on the child (same ``name``) are not duplicated.
        Multi-level inheritance is handled by processing parents before
        children.
        """
        by_name: Dict[str, Dict] = {c["name"]: c for c in classes}

        def _collect_inherited(cls_dict: Dict, visited: set) -> List[Dict]:
            parent_name = cls_dict.get("parent", "")
            if not parent_name or parent_name in visited:
                return []
            parent = by_name.get(parent_name)
            if not parent:
                return []
            visited.add(parent_name)
            # Recurse first so grandparent properties are included
            grandparent_props = _collect_inherited(parent, visited)
            result = list(grandparent_props)
            for prop in parent.get("dataProperties", []):
                inherited_from = prop.get("inheritedFrom", parent_name)
                if prop.get("inherited"):
                    inherited_from = prop["inheritedFrom"]
                result.append(
                    {
                        "name": prop.get("name", ""),
                        "localName": prop.get("localName", prop.get("name", "")),
                        "label": prop.get("label", prop.get("name", "")),
                        "uri": prop.get("uri", ""),
                        "inherited": True,
                        "inheritedFrom": inherited_from,
                    }
                )
            return result

        for cls in classes:
            own_names = {p.get("name", "") for p in cls.get("dataProperties", [])}
            inherited = _collect_inherited(cls, set())
            for prop in inherited:
                if prop["name"] and prop["name"] not in own_names:
                    cls["dataProperties"].append(prop)
                    own_names.add(prop["name"])

        return classes

    def get_properties(self) -> List[Dict[str, str]]:
        """Extract all OWL properties from the ontology.

        Returns:
            List of dicts with 'uri', 'name', 'label', 'comment', 'type', 'domain', 'range'
        """
        properties = []

        # Get all object properties and datatype properties
        prop_types = [
            (OWL.ObjectProperty, "ObjectProperty"),
            (OWL.DatatypeProperty, "DatatypeProperty"),
        ]

        for prop_class, prop_type in prop_types:
            for prop in self.graph.subjects(RDF.type, prop_class):
                # Skip blank nodes
                if isinstance(prop, BNode):
                    continue

                # Get local name
                uri = str(prop)
                name = self._extract_local_name(uri)

                # Get label
                label = None
                label_lang = None
                for lbl in self.graph.objects(prop, RDFS.label):
                    label = str(lbl)
                    label_lang = getattr(lbl, "language", None)
                    break

                # Get comment
                comment, comment_lang = _description(self.graph, prop)

                # Get domain - extract local name
                domain = None
                domain_uri = ""
                for dom in self.graph.objects(prop, RDFS.domain):
                    domain_uri = str(dom)
                    domain = self._extract_local_name(domain_uri)
                    break

                # Get range - extract local name
                range_val = None
                range_uri = ""
                for rng in self.graph.objects(prop, RDFS.range):
                    range_uri = str(rng)
                    range_val = self._extract_local_name(range_uri)
                    break

                properties.append(
                    {
                        "uri": uri,
                        "name": name,
                        "label": label or name,
                        "label_lang": label_lang,
                        "comment": comment,
                        "comment_lang": comment_lang,
                        "type": prop_type,
                        "domain": domain or "",
                        "domain_uri": domain_uri,
                        "range": range_val or "",
                        "range_uri": range_uri,
                    }
                )

        return sorted(properties, key=lambda x: x["name"])

    def get_ontology_info(self) -> Dict[str, Any]:
        """Get basic ontology information.

        Returns:
            Dict with 'uri', 'label', 'comment', 'namespace'
        """
        # Find ontology resource
        for onto in self.graph.subjects(RDF.type, OWL.Ontology):
            uri = str(onto)

            # Get label
            label = None
            label_lang = None
            for lbl in self.graph.objects(onto, RDFS.label):
                label = str(lbl)
                label_lang = getattr(lbl, "language", None)
                break

            # Get comment
            comment = None
            comment_lang = None
            for cmt in self.graph.objects(onto, RDFS.comment):
                comment = str(cmt)
                comment_lang = getattr(cmt, "language", None)
                break

            # Determine namespace (add # if not present)
            namespace = uri
            if not namespace.endswith("#") and not namespace.endswith("/"):
                namespace = namespace + "#"

            return {
                "uri": uri,
                "label": label or self._extract_local_name(uri) or "Ontology",
                "label_lang": label_lang,
                "comment": comment or "",
                "comment_lang": comment_lang,
                "namespace": namespace,
            }

        # No owl:Ontology declaration in the file. Fall back to the default
        # base URI for BOTH ``uri`` and ``namespace`` — never the literal
        # "Unknown", which used to leak into the domain's stored base_uri and
        # surface on the Registry Browse page. The empty label lets importers
        # fall back to the domain name.
        return {
            "uri": DEFAULT_BASE_URI,
            "label": "",
            "label_lang": None,
            "comment": "",
            "comment_lang": None,
            "namespace": DEFAULT_BASE_URI,
        }

    def get_rdf_extras(
        self,
        ontology_info: Dict[str, Any] = None,
        classes: List[Dict] = None,
        properties: List[Dict] = None,
    ) -> dict:
        """Extract unmodeled RDF triples without repeating supplied parse work."""
        ontology_info = ontology_info or self.get_ontology_info()
        classes = classes if classes is not None else self.get_classes()
        properties = properties if properties is not None else self.get_properties()
        return OntologyRdfExtras().extract(
            self.graph,
            ontology_uri=ontology_info["uri"],
            class_uris={item["uri"] for item in classes if item.get("uri")},
            property_uris={item["uri"] for item in properties if item.get("uri")},
        )

    def get_constraints(self) -> List[Dict]:
        """Extract property constraints from the ontology.

        Returns:
            List of constraint dicts with 'type', 'property', 'className', 'value', etc.
        """
        constraints = []

        # Extract property characteristics
        property_characteristics = [
            (OWL.FunctionalProperty, "functional"),
            (OWL.InverseFunctionalProperty, "inverseFunctional"),
            (OWL.TransitiveProperty, "transitive"),
            (OWL.SymmetricProperty, "symmetric"),
            (OWL.AsymmetricProperty, "asymmetric"),
            (OWL.ReflexiveProperty, "reflexive"),
            (OWL.IrreflexiveProperty, "irreflexive"),
        ]

        for prop_class, constraint_type in property_characteristics:
            for prop in self.graph.subjects(RDF.type, prop_class):
                if isinstance(prop, BNode):
                    continue
                prop_uri = str(prop)
                prop_name = self._extract_local_name(prop_uri)
                constraints.append(
                    {
                        "type": constraint_type,
                        "property": prop_name,
                        "propertyUri": prop_uri,
                    }
                )

        # Extract cardinality and value restrictions from subClassOf
        for cls in self.graph.subjects(RDF.type, OWL.Class):
            if isinstance(cls, BNode):
                continue
            cls_uri = str(cls)
            cls_name = self._extract_local_name(cls_uri)

            for restriction in self.graph.objects(cls, RDFS.subClassOf):
                # Check if it's a restriction
                if (restriction, RDF.type, OWL.Restriction) not in self.graph:
                    continue

                # Get the property
                prop_uri = None
                for p in self.graph.objects(restriction, OWL.onProperty):
                    prop_uri = str(p)
                    break

                if not prop_uri:
                    continue

                prop_name = self._extract_local_name(prop_uri)

                # Check for cardinality constraints
                for card_val in self.graph.objects(restriction, OWL.minCardinality):
                    constraints.append(
                        {
                            "type": "minCardinality",
                            "property": prop_name,
                            "propertyUri": prop_uri,
                            "className": cls_name,
                            "classUri": cls_uri,
                            "cardinalityValue": int(card_val),
                        }
                    )

                for card_val in self.graph.objects(restriction, OWL.maxCardinality):
                    constraints.append(
                        {
                            "type": "maxCardinality",
                            "property": prop_name,
                            "propertyUri": prop_uri,
                            "className": cls_name,
                            "classUri": cls_uri,
                            "cardinalityValue": int(card_val),
                        }
                    )

                for card_val in self.graph.objects(restriction, OWL.cardinality):
                    constraints.append(
                        {
                            "type": "exactCardinality",
                            "property": prop_name,
                            "propertyUri": prop_uri,
                            "className": cls_name,
                            "classUri": cls_uri,
                            "cardinalityValue": int(card_val),
                        }
                    )

                # Check for allValuesFrom
                for val_class in self.graph.objects(restriction, OWL.allValuesFrom):
                    if not isinstance(val_class, BNode):
                        val_class_uri = str(val_class)
                        constraints.append(
                            {
                                "type": "allValuesFrom",
                                "property": prop_name,
                                "propertyUri": prop_uri,
                                "className": cls_name,
                                "classUri": cls_uri,
                                "valueClass": self._extract_local_name(val_class_uri),
                            }
                        )

                # Check for someValuesFrom
                for val_class in self.graph.objects(restriction, OWL.someValuesFrom):
                    if not isinstance(val_class, BNode):
                        val_class_uri = str(val_class)
                        constraints.append(
                            {
                                "type": "someValuesFrom",
                                "property": prop_name,
                                "propertyUri": prop_uri,
                                "className": cls_name,
                                "classUri": cls_uri,
                                "valueClass": self._extract_local_name(val_class_uri),
                            }
                        )

                # Check for hasValue
                for val in self.graph.objects(restriction, OWL.hasValue):
                    constraints.append(
                        {
                            "type": "hasValue",
                            "property": prop_name,
                            "propertyUri": prop_uri,
                            "className": cls_name,
                            "classUri": cls_uri,
                            "hasValue": str(val),
                        }
                    )

        # Extract OntoBricks value constraints
        for constraint_res in self.graph.subjects(
            RDF.type, ONTOBRICKS_NS.ValueConstraint
        ):
            constraint = {"type": "valueCheck"}

            for cls in self.graph.objects(constraint_res, ONTOBRICKS_NS.appliesTo):
                constraint["className"] = self._extract_local_name(str(cls))

            for attr in self.graph.objects(constraint_res, ONTOBRICKS_NS.onAttribute):
                constraint["attributeName"] = str(attr)

            for check_type in self.graph.objects(
                constraint_res, ONTOBRICKS_NS.checkType
            ):
                constraint["checkType"] = str(check_type)

            for check_val in self.graph.objects(
                constraint_res, ONTOBRICKS_NS.checkValue
            ):
                constraint["checkValue"] = str(check_val)

            for case_sens in self.graph.objects(
                constraint_res, ONTOBRICKS_NS.caseSensitive
            ):
                constraint["caseSensitive"] = str(case_sens).lower() == "true"

            if constraint.get("className") and constraint.get("checkType"):
                constraints.append(constraint)

        # Extract OntoBricks global rules
        for rule_res in self.graph.subjects(RDF.type, ONTOBRICKS_NS.GlobalRule):
            for rule_name in self.graph.objects(rule_res, ONTOBRICKS_NS.ruleName):
                constraints.append({"type": "globalRule", "ruleName": str(rule_name)})

        return constraints

    def get_if_then_rules(self) -> List[Dict]:
        """Extract IF-THEN rules from the ontology.

        Returns:
            List of rule dicts with 'name', 'description', 'antecedent', 'consequent'
        """
        rules = []

        for rule_res in _if_then_rule_nodes(self.graph):
            rule = {}

            for label in self.graph.objects(rule_res, RDFS.label):
                rule["name"] = str(label)

            for comment in self.graph.objects(rule_res, RDFS.comment):
                rule["description"] = str(comment)

            for ant in self.graph.objects(rule_res, ONTOBRICKS_NS.antecedent):
                rule["antecedent"] = str(ant)

            for cons in self.graph.objects(rule_res, ONTOBRICKS_NS.consequent):
                rule["consequent"] = str(cons)

            if rule.get("name") and rule.get("antecedent") and rule.get("consequent"):
                rules.append(rule)

        return rules

    _EXPRESSION_TYPES = frozenset(
        {"unionOf", "intersectionOf", "complementOf", "oneOf"}
    )

    def get_axioms_and_expressions(self) -> Dict[str, List[Dict]]:
        """Extract OWL axioms and class expressions as two separate lists.

        Returns:
            Dict with ``'axioms'`` (logical assertions) and ``'expressions'``
            (class compositions: unionOf, intersectionOf, complementOf, oneOf).
        """
        all_items = self._get_all_axiom_items()
        axioms = [a for a in all_items if a.get("type") not in self._EXPRESSION_TYPES]
        expressions = [a for a in all_items if a.get("type") in self._EXPRESSION_TYPES]
        return {"axioms": axioms, "expressions": expressions}

    def get_axioms(self) -> List[Dict]:
        """Extract OWL axioms from the ontology (backward-compat: returns all items).

        Returns:
            List of axiom dicts with 'type', 'subject', 'objects', etc.
        """
        return self._get_all_axiom_items()

    def _resolve_expression_subjects(self, subj, group_uris: set) -> List:
        """Resolve the named class(es) owning a class-expression subject node.

        Anonymous ``owl:Class`` expressions are linked via
        ``<Class> owl:equivalentClass [ a owl:Class ; owl:oneOf/unionOf/... ]``.
        Datatype enumerations (``rdfs:Datatype``) and entity groups are skipped.
        """
        if (subj, RDF.type, RDFS.Datatype) in self.graph:
            return []
        if isinstance(subj, BNode):
            return [
                cls
                for cls in self.graph.subjects(OWL.equivalentClass, subj)
                if not isinstance(cls, BNode) and str(cls) not in group_uris
            ]
        return [] if str(subj) in group_uris else [subj]

    def _get_all_axiom_items(self) -> List[Dict]:
        """Internal: extract all axiom-like items (axioms + expressions) from the graph."""
        axioms = []
        group_uris = self._get_group_class_uris()

        # Extract equivalentClass axioms
        for subj in self.graph.subjects(OWL.equivalentClass, None):
            if isinstance(subj, BNode):
                continue
            subj_uri = str(subj)

            objects = []
            for obj in self.graph.objects(subj, OWL.equivalentClass):
                if not isinstance(obj, BNode):
                    objects.append(self._extract_local_name(str(obj)))

            if objects:
                axioms.append(
                    {
                        "type": "equivalentClass",
                        "subject": self._extract_local_name(subj_uri),
                        "subjectUri": subj_uri,
                        "objects": objects,
                    }
                )

        # Extract disjointWith axioms
        for subj in self.graph.subjects(OWL.disjointWith, None):
            if isinstance(subj, BNode):
                continue
            subj_uri = str(subj)

            objects = []
            for obj in self.graph.objects(subj, OWL.disjointWith):
                if not isinstance(obj, BNode):
                    objects.append(self._extract_local_name(str(obj)))

            if objects:
                axioms.append(
                    {
                        "type": "disjointWith",
                        "subject": self._extract_local_name(subj_uri),
                        "subjectUri": subj_uri,
                        "objects": objects,
                    }
                )

        # Extract inverseOf axioms
        for subj in self.graph.subjects(OWL.inverseOf, None):
            if isinstance(subj, BNode):
                continue
            subj_uri = str(subj)

            objects = []
            for obj in self.graph.objects(subj, OWL.inverseOf):
                if not isinstance(obj, BNode):
                    objects.append(self._extract_local_name(str(obj)))

            if objects:
                axioms.append(
                    {
                        "type": "inverseOf",
                        "subject": self._extract_local_name(subj_uri),
                        "subjectUri": subj_uri,
                        "objects": objects,
                    }
                )

        # Extract propertyDisjointWith axioms
        for subj in self.graph.subjects(OWL.propertyDisjointWith, None):
            if isinstance(subj, BNode):
                continue
            subj_uri = str(subj)

            objects = []
            for obj in self.graph.objects(subj, OWL.propertyDisjointWith):
                if not isinstance(obj, BNode):
                    objects.append(self._extract_local_name(str(obj)))

            if objects:
                axioms.append(
                    {
                        "type": "disjointProperties",
                        "subject": self._extract_local_name(subj_uri),
                        "subjectUri": subj_uri,
                        "objects": objects,
                    }
                )

        # Extract propertyChainAxiom
        for subj in self.graph.subjects(OWL.propertyChainAxiom, None):
            if isinstance(subj, BNode):
                continue
            subj_uri = str(subj)

            for chain_node in self.graph.objects(subj, OWL.propertyChainAxiom):
                # Parse RDF list
                chain = self._parse_rdf_list(chain_node)
                if len(chain) >= 2:
                    axioms.append(
                        {
                            "type": "propertyChain",
                            "resultProperty": self._extract_local_name(subj_uri),
                            "resultPropertyUri": subj_uri,
                            "chain": [self._extract_local_name(p) for p in chain],
                        }
                    )

        # Extract unionOf
        for subj in self.graph.subjects(OWL.unionOf, None):
            owners = self._resolve_expression_subjects(subj, group_uris)
            if not owners:
                continue

            for list_node in self.graph.objects(subj, OWL.unionOf):
                members = self._parse_rdf_list(list_node)
                if members:
                    member_names = [self._extract_local_name(m) for m in members]
                    for owner in owners:
                        owner_uri = str(owner)
                        axioms.append(
                            {
                                "type": "unionOf",
                                "subject": self._extract_local_name(owner_uri),
                                "subjectUri": owner_uri,
                                "objects": list(member_names),
                            }
                        )

        # Extract intersectionOf
        for subj in self.graph.subjects(OWL.intersectionOf, None):
            owners = self._resolve_expression_subjects(subj, group_uris)
            if not owners:
                continue

            for list_node in self.graph.objects(subj, OWL.intersectionOf):
                members = self._parse_rdf_list(list_node)
                if members:
                    member_names = [self._extract_local_name(m) for m in members]
                    for owner in owners:
                        owner_uri = str(owner)
                        axioms.append(
                            {
                                "type": "intersectionOf",
                                "subject": self._extract_local_name(owner_uri),
                                "subjectUri": owner_uri,
                                "objects": list(member_names),
                            }
                        )

        # Extract complementOf
        for subj in self.graph.subjects(OWL.complementOf, None):
            owners = self._resolve_expression_subjects(subj, group_uris)
            if not owners:
                continue

            for obj in self.graph.objects(subj, OWL.complementOf):
                if not isinstance(obj, BNode):
                    obj_name = self._extract_local_name(str(obj))
                    for owner in owners:
                        owner_uri = str(owner)
                        axioms.append(
                            {
                                "type": "complementOf",
                                "subject": self._extract_local_name(owner_uri),
                                "subjectUri": owner_uri,
                                "objects": [obj_name],
                            }
                        )

        # Extract oneOf (class enumeration of individuals)
        for subj in self.graph.subjects(OWL.oneOf, None):
            owners = self._resolve_expression_subjects(subj, group_uris)
            if not owners:
                continue

            for list_node in self.graph.objects(subj, OWL.oneOf):
                individuals = self._parse_rdf_list(list_node)
                if individuals:
                    ind_names = [self._extract_local_name(i) for i in individuals]
                    for owner in owners:
                        owner_uri = str(owner)
                        axioms.append(
                            {
                                "type": "oneOf",
                                "subject": self._extract_local_name(owner_uri),
                                "subjectUri": owner_uri,
                                "individuals": list(ind_names),
                            }
                        )

        return axioms

    def _parse_rdf_list_nodes(self, node) -> List:
        """Parse an RDF list and return member nodes (including blank nodes)."""
        from rdflib import RDF as RDF_NS

        items = []
        current = node
        nil_uri = str(RDF_NS.nil)

        while current and str(current) != nil_uri:
            for first in self.graph.objects(current, RDF_NS.first):
                items.append(first)

            rest = None
            for r in self.graph.objects(current, RDF_NS.rest):
                rest = r
                break

            current = rest

        return items

    def _parse_rdf_list(self, node) -> List[str]:
        """Parse an RDF list (collection) and return its items as URIs.

        Args:
            node: Starting node of the RDF list

        Returns:
            List of URI strings
        """
        from rdflib import RDF as RDF_NS

        items = []
        current = node

        # Handle RDF nil
        nil_uri = str(RDF_NS.nil)

        while current and str(current) != nil_uri:
            # Get first item
            for first in self.graph.objects(current, RDF_NS.first):
                if not isinstance(first, BNode):
                    items.append(str(first))

            # Move to rest
            rest = None
            for r in self.graph.objects(current, RDF_NS.rest):
                rest = r
                break

            current = rest

        return items
