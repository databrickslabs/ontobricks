"""Write and read the source/target pairs of a reused relationship (#286)."""

from __future__ import annotations

import json
from typing import Any, Callable, Dict, List, Tuple

from rdflib import Graph, Literal, Namespace, URIRef
from rdflib.namespace import OWL, RDF, RDFS

from back.core.logging import get_logger
from back.core.w3c.PropertyUsages import USAGES_KEY, PropertyUsages
from back.core.w3c.rdf_utils import uri_local_name
from shared.config.constants import ONTOBRICKS_NS

logger = get_logger(__name__)

SCHEMA = Namespace("https://schema.org/")
_SCHEMA_NAMESPACES = (SCHEMA, Namespace("http://schema.org/"))
_USAGES = ONTOBRICKS_NS[USAGES_KEY]


class PropertyUsagesRdf:
    """Map several (domain, range) pairs to and from RDF.

    Several ``rdfs:domain`` values mean "all of them at once", so a reasoner
    would type every Document as a Dataset. ``schema:domainIncludes`` /
    ``rangeIncludes`` carry the intended "one of" meaning for other tools, and
    an ``ontobricks:usages`` annotation keeps which source goes with which target.
    """

    HINTS = frozenset(
        str(ns[name]) for ns in _SCHEMA_NAMESPACES for name in ("domainIncludes", "rangeIncludes")
    )

    def __init__(self, graph: Graph) -> None:
        self.graph = graph

    def write(
        self, prop_uri: URIRef, prop: Dict[str, Any], resolve: Callable[[str], Any]
    ) -> bool:
        """Declare the pairs of *prop*; *resolve* turns a class name into its IRI.

        Returns:
            False when *prop* has a single pair, which ``rdfs:domain`` / ``range`` express.
        """
        names = PropertyUsages.pairs(prop)
        if len(names) < 2:
            return False
        pairs = [(resolve(p["domain"]), resolve(p["range"])) for p in names]
        self.graph.bind("schema", SCHEMA)
        for domain, range_ in pairs:
            if domain:
                self.graph.add((prop_uri, SCHEMA.domainIncludes, domain))
            if range_:
                self.graph.add((prop_uri, SCHEMA.rangeIncludes, range_))
        value = json.dumps([[str(d or ""), str(r or "")] for d, r in pairs])
        self.graph.add((prop_uri, _USAGES, Literal(value)))
        return True

    def is_annotated(self, prop_uri: Any) -> bool:
        """True when the exact pairs are recorded on *prop_uri*."""
        return (URIRef(str(prop_uri)), _USAGES, None) in self.graph

    def pairs(self, prop_uri: Any) -> List[Tuple[str, str]]:
        """The (domain IRI, range IRI) pairs of *prop_uri*, ``[]`` when none can be told."""
        return self._annotated_pairs(prop_uri) or self._hinted_pairs(prop_uri)

    def read(self, prop_uri: Any) -> Dict[str, Any]:
        """Model fields for the pairs of a relationship; ``{}`` when it has none."""
        if (prop_uri, RDF.type, OWL.ObjectProperty) not in self.graph:
            return {}
        pairs = self.pairs(prop_uri)
        if not pairs:
            return {}
        named = [{"domain": uri_local_name(d), "range": uri_local_name(r)} for d, r in pairs]
        fields: Dict[str, Any] = {
            **named[0],
            "domain_uri": pairs[0][0],
            "range_uri": pairs[0][1],
        }
        if len(named) > 1:
            fields[USAGES_KEY] = named
        return fields

    def _annotated_pairs(self, prop_uri: Any) -> List[Tuple[str, str]]:
        value = self.graph.value(prop_uri, _USAGES)
        if value is None:
            return []
        try:
            return [(str(domain), str(range_)) for domain, range_ in json.loads(str(value))]
        except (TypeError, ValueError):
            logger.warning("Ignoring unreadable usages annotation on %s", prop_uri)
            return []

    def _hinted_pairs(self, prop_uri: Any) -> List[Tuple[str, str]]:
        """Pairs from another tool's hints, only when the pairing leaves no doubt.

        Two sources and two targets could pair up in several ways, and a class
        the file does not declare has no entity to link: both stay untouched as
        preserved triples.
        """
        if any((prop_uri, side, None) in self.graph for side in (RDFS.domain, RDFS.range)):
            return []
        domains, ranges = (
            sorted({o for ns in _SCHEMA_NAMESPACES for o in self.graph.objects(prop_uri, ns[name])})
            for name in ("domainIncludes", "rangeIncludes")
        )
        if not domains or not ranges or min(len(domains), len(ranges)) > 1:
            return []
        if not all(self._is_declared_class(c) for c in [*domains, *ranges]):
            return []
        return [(str(d), str(r)) for d in domains for r in ranges]

    def _is_declared_class(self, node: Any) -> bool:
        return any((node, RDF.type, kind) in self.graph for kind in (OWL.Class, RDFS.Class))
