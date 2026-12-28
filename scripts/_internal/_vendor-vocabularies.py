#!/usr/bin/env python3
"""Rebuild the bundled vocabularies in ``src/resources/vocabularies/`` (issue #287).

Each source is a version-pinned official distribution checked against its
SHA-256. The output keeps the upstream triples unchanged (SKOS is converted from
RDF/XML to Turtle) and appends one clearly delimited block: an ``rdfs:comment``
for every term that has none, copied verbatim from the term's own ``skos:definition`` / ``prov:definition`` (PROV-O: then
``prov:editorsDefinition``, then the definition of the term named by
``prov:sharesDefinitionWith`` or ``prov:qualifiedForm``). Each appended triple
names the predicate its text was copied from. Nothing else changes. The license
texts named in the headers are kept in the same folder, which ships with the app.

Usage:
    uv run --frozen python scripts/_internal/_vendor-vocabularies.py [--source-dir DIR]

``--source-dir`` reads already downloaded files (named as in ``SOURCES``)
instead of fetching them; the checksums are verified either way.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import textwrap
import urllib.request
from pathlib import Path

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import OWL, RDF, RDFS, SKOS

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "src" / "resources" / "vocabularies"
PROV = "http://www.w3.org/ns/prov#"
PROV_DEFINITION = URIRef(PROV + "definition")
PROV_EDITORS_DEFINITION = URIRef(PROV + "editorsDefinition")
# Predicates pointing at another term whose definition this term shares.
PROV_DEFINITION_LINKS = (URIRef(PROV + "sharesDefinitionWith"), URIRef(PROV + "qualifiedForm"))
TERM_TYPES = (OWL.Class, RDFS.Class, RDF.Property, OWL.ObjectProperty, OWL.DatatypeProperty)

# Notice required by the W3C Document License (2023); "{}" is the title and URI of the document.
W3C_NOTICE = (
    "Copyright © 2023 W3C®. This software or document includes material copied from "
    "or derived from {}."
)

SOURCES = [
    {
        "out": "skos.ttl",
        "title": "SKOS Simple Knowledge Organization System - W3C Recommendation 18 August 2009",
        "url": "https://www.w3.org/2009/08/skos-reference/skos.rdf",
        "file": "skos.rdf",
        "format": "xml",
        "sha256": "e79633b8d0564816cee8a99f5c9acf9a0e6fc7257c7209acd684ecad53a89dd6",
        "namespace": "http://www.w3.org/2004/02/skos/core#",
        "definition": SKOS.definition,
        "own": (SKOS.definition,),
        "links": (),
        "license": (
            "W3C Document License (2023), https://www.w3.org/copyright/document-license-2023/ "
            "(full text: src/resources/vocabularies/w3c-document-license-2023.txt). "
            "Original document: Copyright © 2009 W3C® (MIT, ERCIM, Keio), All Rights Reserved."
        ),
        "notice": W3C_NOTICE.format(
            "SKOS Simple Knowledge Organization System Reference, "
            "https://www.w3.org/TR/2009/REC-skos-reference-20090818/"
        ),
    },
    {
        "out": "dcterms.ttl",
        "title": "DCMI Metadata Terms (dcterms namespace) - release 2020-01-20",
        "url": "https://www.dublincore.org/specifications/dublin-core/dcmi-terms/dublin_core_terms.ttl",
        "file": "dublin_core_terms.ttl",
        "format": "turtle",
        "sha256": "13df401072dd7015bf9d75162f3e41c8138075304b7b9cc1aa1e9c16db976797",
        "namespace": "http://purl.org/dc/terms/",
        "definition": None,
        "own": (),
        "links": (),
        "license": (
            "Creative Commons Attribution 4.0 International (CC BY 4.0), https://creativecommons.org/licenses/by/4.0/. "
            "Copyright (c) DCMI, https://www.dublincore.org/specifications/dublin-core/dcmi-terms/2020-01-20/ "
            "(full text: src/resources/vocabularies/dcterms-CC-BY-4.0-LICENSE.txt)"
        ),
    },
    {
        "out": "provo.ttl",
        "title": "PROV-O: The PROV Ontology - W3C Recommendation 30 April 2013",
        "url": "https://www.w3.org/ns/prov-o.ttl",
        "file": "prov-o.ttl",
        "format": "turtle",
        "sha256": "7d203989f67b38bca572253942acc5a1bf24ce3ccfece16f072dcb4be2b79a96",
        "namespace": "http://www.w3.org/ns/prov#",
        "definition": PROV_DEFINITION,
        "own": (PROV_DEFINITION, PROV_EDITORS_DEFINITION),
        "links": PROV_DEFINITION_LINKS,
        "license": (
            "W3C Document License (2023), https://www.w3.org/copyright/document-license-2023/ "
            "(full text: src/resources/vocabularies/w3c-document-license-2023.txt). "
            "Original document: Copyright © 2011-2013 W3C® (MIT, ERCIM, Keio, Beihang), All Rights Reserved."
        ),
        "notice": W3C_NOTICE.format(
            "PROV-O: The PROV Ontology, https://www.w3.org/TR/2013/REC-prov-o-20130430/"
        ),
    },
]


class VocabularyVendor:
    """Fetch, verify and write one bundled vocabulary."""

    def __init__(self, source: dict, source_dir: Path | None) -> None:
        self.source = source
        self.source_dir = source_dir

    def raw_bytes(self) -> bytes:
        if self.source_dir:
            data = (self.source_dir / self.source["file"]).read_bytes()
        else:
            request = urllib.request.Request(self.source["url"], headers={"Accept": "*/*"})
            with urllib.request.urlopen(
                request, timeout=60
            ) as response:  # noqa: S310 (pinned https URL)
                data = response.read()
        digest = hashlib.sha256(data).hexdigest()
        if digest != self.source["sha256"]:
            raise SystemExit(
                f"{self.source['file']}: checksum {digest} does not match the pinned {self.source['sha256']}"
            )
        return data

    def body(self, data: bytes, graph: Graph) -> str:
        if self.source["format"] == "turtle":
            return data.decode("utf-8")
        return graph.serialize(format="turtle")

    def _own_text(self, graph: Graph, term: URIRef):
        """First ``(literal, predicate)`` among the term's own definitions."""
        for predicate in self.source["own"]:
            literal = next(iter(sorted(graph.objects(term, predicate))), None)
            if isinstance(literal, Literal) and str(literal).strip():
                return literal, predicate
        return None

    def _text_for(self, graph: Graph, term: URIRef):
        """``(literal, provenance)`` for a term without ``rdfs:comment``, or ``None``."""
        found = self._own_text(graph, term)
        if found:
            return found[0], found[1].n3(graph.namespace_manager)
        for link in self.source["links"]:
            for target in sorted(graph.objects(term, link)):
                # qualifiedForm also names the qualified property: only a class carries the definition.
                if not isinstance(target, URIRef) or (target, RDF.type, OWL.Class) not in graph:
                    continue
                found = self._own_text(graph, target)
                if found:
                    nm = graph.namespace_manager
                    return found[0], f"{found[1].n3(nm)} of {target.n3(nm)} via {link.n3(nm)}"
        return None

    def derived_comments(self, graph: Graph) -> list[str]:
        """N-Triples lines adding ``rdfs:comment`` from the term's own definition."""
        if not self.source["own"]:
            return []
        namespace = self.source["namespace"]
        terms = {
            s
            for t in TERM_TYPES
            for s in graph.subjects(RDF.type, t)
            if isinstance(s, URIRef) and str(s).startswith(namespace)
        }
        lines = []
        for term in sorted(terms):
            if any(str(c).strip() for c in graph.objects(term, RDFS.comment)):
                continue
            found = self._text_for(graph, term)
            if found:
                literal, provenance = found
                single = Graph()
                single.add((term, RDFS.comment, literal))
                # N-Triples: one line, escaped; the file must end with a statement
                # (OntologyParser drops a trailing line it thinks is truncated).
                lines.append(f"# from {provenance}")
                lines.append(single.serialize(format="nt").strip())
        return lines

    def header(self, added: int) -> str:
        src = self.source
        definition = src["definition"]
        lines = [
            f"# {src['title']}",
            f"# Source: {src['url']}",
            f"# SHA-256 of the source file: {src['sha256']}",
            *textwrap.wrap(
                f"License: {src['license']}",
                100,
                initial_indent="# ",
                subsequent_indent="#   ",
                break_long_words=False,
                break_on_hyphens=False,
            ),
            # One line, unwrapped: the notice text is prescribed by the license.
            *([f"# {src['notice']}"] if src.get("notice") else []),
            "# Bundled by OntoBricks (issue #287) with scripts/_internal/_vendor-vocabularies.py.",
        ]
        if src["format"] != "turtle":
            lines.append(
                "# Modification: converted from RDF/XML to Turtle (XML comments are not kept)."
            )
        if definition is not None:
            lines.append(
                f"# Modification: {added} rdfs:comment triples appended at the end, each copied "
                f"verbatim from a definition the vocabulary itself gives (source noted per line)."
            )
        else:
            lines.append(
                "# Modification: none (upstream triples unchanged; only this header is added)."
            )
        return "\n".join(lines) + "\n\n"

    def build(self) -> str:
        data = self.raw_bytes()
        graph = Graph()
        graph.parse(data=data, format=self.source["format"])
        added = self.derived_comments(graph)
        text = (
            self.header(sum(1 for line in added if not line.startswith("#")))
            + self.body(data, graph).rstrip("\n")
            + "\n"
        )
        if added:
            text += (
                "\n# ---- OntoBricks additions: rdfs:comment copied verbatim from the vocabulary's "
                "own definitions, for terms that have no rdfs:comment ----\n"
                + "\n".join(added)
                + "\n"
            )
        return text


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source-dir", type=Path, default=None)
    args = parser.parse_args()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for source in SOURCES:
        text = VocabularyVendor(source, args.source_dir).build()
        (OUT_DIR / source["out"]).write_text(text, encoding="utf-8")
        print(f"wrote {source['out']} ({len(text)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
