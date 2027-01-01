"""Read and write an attribute's allowed values as an ``owl:oneOf`` datatype range."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.collection import Collection
from rdflib.namespace import OWL, RDF, RDFS, XSD

from back.core.logging import get_logger
from back.core.w3c.enum_values import (
    CODE_LIST_FIELD_KEY,
    CODE_LIST_KEY,
    ENUM_KEY,
    ENUM_METADATA_FIELDS,
    code_list_ref,
    normalize_enum_values,
)
from shared.config.constants import ONTOBRICKS_NS

logger = get_logger(__name__)


class OntologyEnumRdf:
    """Map an attribute's allowed values, inline or from a code list, to and from RDF."""

    def __init__(self, graph: Graph) -> None:
        self.graph = graph

    def write_code_list_ref(self, prop_uri: URIRef, attribute: Dict[str, Any]) -> bool:
        """Annotate *prop_uri* with the code list it reads its values from (#364).

        The range stays the plain datatype; the values travel as SKOS triples
        of the same file and are read back through this annotation.

        Returns:
            True when *attribute* references a code list and was annotated.
        """
        ref = code_list_ref(attribute)
        if not ref:
            return False
        self.graph.add((prop_uri, ONTOBRICKS_NS[CODE_LIST_KEY], Literal(ref[CODE_LIST_KEY])))
        self.graph.add(
            (prop_uri, ONTOBRICKS_NS[CODE_LIST_FIELD_KEY], Literal(ref[CODE_LIST_FIELD_KEY]))
        )
        return True

    def write(self, prop_uri: URIRef, attribute: Dict[str, Any]) -> bool:
        """Write the allowed values of *attribute* as the range of *prop_uri*.

        ``owl:oneOf`` can only hold the values, so labels, notations and
        definitions travel in an OntoBricks JSON annotation next to it.

        A code-list reference is annotated as well (see :meth:`write_code_list_ref`),
        but it is not an enumeration range, so the caller keeps the datatype.

        Returns:
            True when *attribute* is an enumeration and its range was written.
        """
        self.write_code_list_ref(prop_uri, attribute)
        entries = normalize_enum_values(attribute.get(ENUM_KEY))
        if not entries:
            return False
        datatype, members = BNode(), BNode()
        Collection(self.graph, members, [Literal(e["value"]) for e in entries])
        self.graph.add((datatype, RDF.type, RDFS.Datatype))
        self.graph.add((datatype, OWL.oneOf, members))
        self.graph.add((prop_uri, RDFS.range, datatype))
        if any(field in e for e in entries for field in ENUM_METADATA_FIELDS):
            text = json.dumps(entries, ensure_ascii=False)
            self.graph.add((prop_uri, ONTOBRICKS_NS[ENUM_KEY], Literal(text)))
        return True

    def has_range(self, prop_uri: URIRef) -> bool:
        """Whether *prop_uri* already carries an enumeration range."""
        return self._members(prop_uri) is not None

    def read(self, prop: Any) -> Dict[str, Any]:
        """Allowed-value fields of *prop*: a code-list reference, an inline
        ``{"enumValues": [...]}`` text enumeration, or an empty dict."""
        ref = self._code_list_ref(prop)
        if ref:
            return ref
        nodes = self._members(prop)
        if not nodes:
            return {}
        if not all(self._is_text(n) for n in nodes):
            logger.warning(
                "Allowed values of %s are not plain text; imported without the list",
                prop,
            )
            return {}
        metadata = self._metadata(prop)
        entries = [metadata.get(str(n), {"value": str(n)}) for n in nodes]
        return {ENUM_KEY: normalize_enum_values(entries)}

    def range_uri(self, prop: Any) -> str:
        """Named range of *prop*; an enumeration reports its base datatype."""
        nodes = self._members(prop)
        if nodes is not None:
            datatypes = {getattr(n, "datatype", None) or XSD.string for n in nodes}
            return str(datatypes.pop() if len(datatypes) == 1 else XSD.string)
        for rng in self.graph.objects(prop, RDFS.range):
            if not isinstance(rng, BNode):
                return str(rng)
        return ""

    def _members(self, prop: Any) -> Optional[List[Any]]:
        """Members of the ``owl:oneOf`` datatype range of *prop*, if it has one."""
        for rng in self.graph.objects(prop, RDFS.range):
            for head in self.graph.objects(rng, OWL.oneOf):
                nodes = list(Collection(self.graph, head))
                if (rng, RDF.type, RDFS.Datatype) in self.graph or (
                    nodes and all(isinstance(n, Literal) for n in nodes)
                ):
                    return nodes
        return None

    def _code_list_ref(self, prop: Any) -> Dict[str, str]:
        uri = next(self.graph.objects(prop, ONTOBRICKS_NS[CODE_LIST_KEY]), None)
        if uri is None:
            return {}
        field = next(self.graph.objects(prop, ONTOBRICKS_NS[CODE_LIST_FIELD_KEY]), None)
        return code_list_ref(
            {CODE_LIST_KEY: str(uri), CODE_LIST_FIELD_KEY: str(field or "")}
        )

    def _metadata(self, prop: Any) -> Dict[str, Dict[str, str]]:
        raw = next(self.graph.objects(prop, ONTOBRICKS_NS[ENUM_KEY]), None)
        if raw is None:
            return {}
        try:
            return {e["value"]: e for e in normalize_enum_values(json.loads(str(raw)))}
        except ValueError:
            logger.warning("Unreadable allowed-value annotation on %s", prop)
            return {}

    @staticmethod
    def _is_text(node: Any) -> bool:
        return (
            isinstance(node, Literal)
            and not node.language
            and node.datatype in (None, XSD.string)
        )
