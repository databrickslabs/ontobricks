"""Companion (adjacency / search) rebuild shared by the SQL serve targets."""

from __future__ import annotations

from back.core.graphdb.SearchCachePolicy import SearchCachePolicy
from back.core.graphdb.serve.ServeContext import ServeContext
from back.core.logging import get_logger

logger = get_logger(__name__)


def rebuild_companions(ctx: ServeContext) -> bool:
    """Rebuild the serve store's companions when the effective switch is on.

    Returns True when a rebuild ran. A store without adjacency support (Neo4j)
    is skipped silently.
    """
    store = ctx.store
    if store is None or not getattr(store, "supports_adjacency", False):
        return False
    if not ctx.search_cache_enabled():
        logger.info("Skipping companion rebuild for %s (search cache off)", ctx.graph_name)
        return False
    ctx.check_cancelled()
    try:
        store.rebuild_adjacency(ctx.graph_name)
    except Exception:
        SearchCachePolicy.mark_graph_cache_pending(ctx.domain)
        raise
    SearchCachePolicy.mark_graph_cache_ready(ctx.domain)
    return True
