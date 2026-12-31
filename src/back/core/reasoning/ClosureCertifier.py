"""Derivation certificates for the OWL 2 RL closure.

``owlrl`` returns the closure but not the steps that led to it. This module
derives the same graph again with ``open-ontologies-lite``, which writes every
step down, and reports which of the ``owlrl`` inferences those steps cover.
"""

from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from rdflib import Graph

from back.core.errors import InfrastructureError
from back.core.logging import get_logger
from back.core.reasoning.results.InferredTriple import InferredTriple

logger = get_logger(__name__)

_UNCOVERED_SAMPLE = 20


class ClosureCertifier:
    """Write a replayable derivation certificate for an OWL 2 RL closure."""

    def certify(
        self,
        asserted: Graph,
        inferred: List[InferredTriple],
        certificate_dir: Path,
    ) -> Dict[str, Any]:
        """Write the certificate for *asserted* and compare it with *inferred*.

        Args:
            asserted: The graph as it was before the closure was computed.
            inferred: The triples ``owlrl`` inferred from it.
            certificate_dir: Directory that receives ``rules.tsv``,
                ``asserted.tsv`` and ``horn.tsv``.

        Returns:
            Counts of inferred triples with and without a derivation, and a
            sample of those without one. A triple without a derivation is not
            wrong: its rule is outside the certified rule table.

        Raises:
            InfrastructureError: If ``open-ontologies-lite`` is not installed.
        """
        try:
            from open_ontologies_lite import AsWrittenStore, run_horn
        except ImportError as exc:
            raise InfrastructureError(
                "Derivation certificates need the 'certificates' extra "
                "(uv sync --extra certificates)"
            ) from exc

        store = AsWrittenStore()
        store.load(asserted.serialize(format="nt").encode("utf-8"), format=_ntriples())
        result = run_horn(store, certificate_dir=certificate_dir)

        derived = self._as_strings(result.derived())
        claimed = {(t.subject, t.predicate, t.object) for t in inferred}
        uncovered = sorted(claimed - derived)
        logger.info(
            "Derivation certificate: %d of %d inferred triples covered",
            len(claimed) - len(uncovered),
            len(claimed),
        )
        return {
            "directory": str(certificate_dir),
            "derivation_steps": len(result.steps),
            "covered_count": len(claimed) - len(uncovered),
            "uncovered_count": len(uncovered),
            "uncovered_sample": [list(t) for t in uncovered[:_UNCOVERED_SAMPLE]],
        }

    @staticmethod
    def _as_strings(facts: Set[Tuple[str, str, str]]) -> Set[Tuple[str, str, str]]:
        """Convert N-Triples terms to the plain strings InferredTriple holds."""
        graph = Graph()
        graph.parse(data="".join(" ".join(f) + " .\n" for f in facts), format="nt")
        return {(str(s), str(p), str(o)) for s, p, o in graph}


def _ntriples():
    from pyoxigraph import RdfFormat

    return RdfFormat.N_TRIPLES
