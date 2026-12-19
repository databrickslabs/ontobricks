/**
 * Context -> Publication Workflow: Draft checklist & Consistency checks detail.
 *
 * Pure state-to-view helpers consumed by domain-review.js so the Draft stage
 * box and the Consistency checks card stay in sync as each parallel fetch
 * resolves (detail, overview, graph, team).
 *
 * Exposes window.ReviewChecklist:
 *   computeItems(state)
 *   renderDraftChecklist(state, status)
 *   renderReadinessDetails(state)
 */
(function () {
    'use strict';

    const SERVE_LABELS = {
        lakehouse: 'Lakehouse',
        lakebase: 'Lakebase',
        neo4j: 'Neo4j',
    };

    const MAX_PREVIEW_ITEMS = 3;

    function esc(v) {
        if (typeof escapeHtml === 'function') return escapeHtml(String(v ?? ''));
        return String(v ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;');
    }

    function itemName(entry) {
        if (!entry) return '';
        if (typeof entry === 'string') return entry;
        return entry.label || entry.name || entry.localName || entry.entity || entry.property || '';
    }

    function formatPreviewList(label, list) {
        if (!Array.isArray(list) || !list.length) return '';
        const names = list.map(itemName).filter(Boolean);
        const head = names.slice(0, MAX_PREVIEW_ITEMS).map(esc).join(', ');
        const extra = names.length > MAX_PREVIEW_ITEMS
            ? ' +' + (names.length - MAX_PREVIEW_ITEMS) + ' more'
            : '';
        return esc(label) + ' (' + list.length + ')' + (head ? ': ' + head + extra : '');
    }

    function isGraphless(state) {
        const d = state && state.detail;
        return Boolean(d && String(d.build_mode || '').toLowerCase() === 'none');
    }

    /**
     * Build the normalized checklist items from the current review state.
     *
     * Each item has:
     *   id, label, state ('loading'|'pass'|'warn'|'fail'), shortStatus,
     *   detailLines (HTML-safe strings), required (bool), href, actionLabel,
     *   adminOnly (bool), inReadiness (bool)
     */
    function computeItems(state) {
        const s = state || {};
        const detail = s.detail || null;
        const overview = s.overview || null;
        const graph = s.graph || null;
        const team = s.team || null;
        const graphless = isGraphless(s);
        const items = [];

        // 1. Ontology
        items.push(buildOntologyItem(overview, s.overviewLoaded, s.overviewError, graphless));

        // 2. Sanity checks (advisory)
        items.push(buildSanityItem(overview, s.overviewLoaded, s.overviewError));

        // 3-5. Graph-backed items: Mapping, SQL Warehouse, Graph prepared
        if (!graphless) {
            items.push(buildMappingItem(overview, s.overviewLoaded, s.overviewError));
            items.push(buildWarehouseItem(overview, s.overviewLoaded, s.overviewError));
            items.push(buildGraphItem(graph, s.graphLoaded, s.graphError, detail));
        }

        // 6. External contexts (shown only when virtual entities reference external contexts)
        const deps = detail && Array.isArray(detail.virtual_entity_dependencies)
            ? detail.virtual_entity_dependencies
            : [];
        if (deps.length > 0) {
            items.push(buildExternalContextsItem(deps));
        }

        // 7. Serve target (graph-backed only)
        if (!graphless) {
            items.push(buildServeTargetItem(detail));
        }

        // 8. Context access (members / reviewers)
        items.push(buildTeamItem(team, s.teamLoaded, s.teamError));

        return items;
    }

    function buildOntologyItem(overview, loaded, err, graphless) {
        const base = {
            id: 'ontology',
            label: 'Ontology',
            required: graphless,
            href: '/ontology/?section=map',
            actionLabel: 'Edit in Studio',
            adminOnly: false,
            inReadiness: true,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !overview) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [esc('Could not check ontology status.')],
            });
        }
        const stats = overview.ontology_stats || {};
        const classes = Number(stats.classes || 0);
        const rels = Number(stats.object_properties || stats.properties || 0);
        const issues = Array.isArray(overview.ontology_issues) ? overview.ontology_issues : [];
        const warnings = Array.isArray(overview.ontology_warnings) ? overview.ontology_warnings : [];

        if (overview.ontology_valid) {
            const detailLines = [
                esc(classes + ' ' + (classes === 1 ? 'entity' : 'entities') + ' · ' +
                    rels + ' ' + (rels === 1 ? 'relationship' : 'relationships')),
            ];
            if (warnings.length) {
                detailLines.push(esc(warnings[0]) + (warnings.length > 1 ? ' (+' + (warnings.length - 1) + ' more)' : ''));
            }
            return Object.assign(base, {
                state: 'pass',
                shortStatus: classes + ' ' + (classes === 1 ? 'entity' : 'entities'),
                detailLines,
            });
        }

        const detailLines = issues.length
            ? issues.slice(0, MAX_PREVIEW_ITEMS).map(esc).concat(
                issues.length > MAX_PREVIEW_ITEMS ? [esc('+' + (issues.length - MAX_PREVIEW_ITEMS) + ' more issue(s)')] : []
            )
            : [esc('Define at least one entity class to start.')];

        return Object.assign(base, {
            state: 'fail',
            shortStatus: classes === 0 ? 'No entities' : (issues.length + ' ' + (issues.length === 1 ? 'issue' : 'issues')),
            actionLabel: classes === 0 ? 'Add entities' : 'Fix in Studio',
            detailLines,
        });
    }

    function buildSanityItem(overview, loaded, err) {
        const base = {
            id: 'sanity',
            label: 'Sanity Checks',
            required: false,
            href: '/ontology/?section=designchecks',
            actionLabel: 'Review',
            adminOnly: false,
            inReadiness: true,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !overview) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [esc('Sanity Checks unavailable.')],
            });
        }
        const dc = overview.design_checks || {};
        const errors = Number(dc.error || 0);
        const warnings = Number(dc.warning || 0);
        const info = Number(dc.info || 0);
        const summary = 'Sanity Checks (advisory): ' + errors + ' errors · ' + warnings + ' warnings · ' + info + ' info';

        if (errors === 0 && warnings === 0) {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: 'Clean',
                detailLines: [esc(summary)],
            });
        }
        const shortParts = [];
        if (errors > 0) shortParts.push(errors + ' ' + (errors === 1 ? 'error' : 'errors'));
        if (warnings > 0) shortParts.push(warnings + ' ' + (warnings === 1 ? 'warning' : 'warnings'));
        return Object.assign(base, {
            state: 'warn',
            shortStatus: shortParts.join(', '),
            detailLines: [esc(summary)],
        });
    }

    function buildMappingItem(overview, loaded, err) {
        const base = {
            id: 'mapping',
            label: 'Mapping',
            required: false,
            href: '/dtwin/?section=sync&tab=visual',
            actionLabel: 'Edit mapping',
            adminOnly: false,
            inReadiness: true,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !overview) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [esc('Could not check mapping status.')],
            });
        }
        const stats = overview.mapping_stats || {};
        const unmappedEnt = Array.isArray(overview.unmapped_entities) ? overview.unmapped_entities : [];
        const unmappedRel = Array.isArray(overview.unmapped_relationships) ? overview.unmapped_relationships : [];
        const unmappedAttr = Array.isArray(overview.unmapped_attributes) ? overview.unmapped_attributes : [];
        const issues = Array.isArray(overview.mapping_issues) ? overview.mapping_issues : [];
        const totalUnmapped = unmappedEnt.length + unmappedRel.length + unmappedAttr.length;

        if (overview.mapping_valid) {
            const ent = Number(stats.entities || 0);
            const rel = Number(stats.relationships || 0);
            return Object.assign(base, {
                state: 'pass',
                shortStatus: 'Complete',
                detailLines: [esc(ent + ' entities · ' + rel + ' relationships mapped')],
            });
        }

        const detailLines = [];
        const entLine = formatPreviewList('Unmapped entities', unmappedEnt);
        const relLine = formatPreviewList('Unmapped relationships', unmappedRel);
        const attrLine = formatPreviewList('Unmapped attributes', unmappedAttr);
        if (entLine) detailLines.push(entLine);
        if (relLine) detailLines.push(relLine);
        if (attrLine) detailLines.push(attrLine);
        if (!detailLines.length && issues.length) {
            detailLines.push(...issues.slice(0, MAX_PREVIEW_ITEMS).map(esc));
        }
        if (!detailLines.length) {
            detailLines.push(esc('Map ontology entities and relationships to Unity Catalog tables.'));
        }

        return Object.assign(base, {
            state: 'fail',
            shortStatus: totalUnmapped > 0 ? totalUnmapped + ' unmapped' : 'Incomplete',
            detailLines,
        });
    }

    function buildWarehouseItem(overview, loaded, err) {
        const base = {
            id: 'warehouse',
            label: 'SQL Warehouse',
            required: false,
            href: '/settings?section=databricks',
            actionLabel: 'Configure',
            adminOnly: true,
            inReadiness: true,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !overview) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [esc('Could not verify SQL Warehouse.')],
            });
        }
        const wid = overview.warehouse && overview.warehouse.warehouse_id;
        if (wid) {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: 'Configured',
                detailLines: [esc('SQL Warehouse is ready.')],
            });
        }
        return Object.assign(base, {
            state: 'fail',
            shortStatus: 'Not configured',
            detailLines: [esc('Required to instantiate the virtual graph on Databricks.')],
        });
    }

    function buildGraphItem(graph, loaded, err, detail) {
        const base = {
            id: 'graph',
            label: 'Graph instantiated',
            required: true,
            href: '/dtwin/?section=sync&tab=build',
            actionLabel: 'Instantiate',
            adminOnly: false,
            inReadiness: true,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !graph) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [esc('Could not check graph instantiation status.')],
            });
        }
        const dtwin = graph.dtwin || {};
        const indicator = dtwin.indicator || '';
        const lastBuild = dtwin.last_built || (detail && detail.last_build) || '';

        if (indicator === 'green') {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: 'Up to date',
                detailLines: [esc(lastBuild ? 'Last instantiated ' + lastBuild : 'Instantiated graph is up to date.')],
            });
        }
        if (indicator === 'orange' || dtwin.needs_rebuild) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Needs re-Instantiate',
                actionLabel: 'Re-Instantiate',
                detailLines: [esc('Model or mapping changed since the last instantiation.')],
            });
        }
        return Object.assign(base, {
            state: 'fail',
            shortStatus: 'Not instantiated',
            detailLines: [esc('Required before submitting this version for review.')],
        });
    }

    function buildExternalContextsItem(deps) {
        const unpublished = deps.filter((d) => !d.is_published);
        const base = {
            id: 'external_contexts',
            label: 'External contexts',
            required: true,
            href: '/ontology/?section=semantic',
            actionLabel: 'Inspect',
            adminOnly: false,
            inReadiness: false,
        };
        if (!unpublished.length) {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: 'All published',
                detailLines: [],
            });
        }
        return Object.assign(base, {
            state: 'fail',
            shortStatus: unpublished.length + ' unpublished',
            detailLines: [esc('Referenced external context versions must be published first.')],
        });
    }

    function buildServeTargetItem(detail) {
        const base = {
            id: 'serve_target',
            label: 'Serve target',
            required: false,
            href: '/domain/?section=serve',
            actionLabel: 'Configure',
            adminOnly: false,
            inReadiness: false,
        };
        if (!detail) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        const backend = String((detail.serve_config && detail.serve_config.backend) || '').toLowerCase();
        if (backend) {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: SERVE_LABELS[backend] || backend,
                detailLines: [],
            });
        }
        return Object.assign(base, {
            state: 'fail',
            shortStatus: 'Not configured',
            detailLines: [esc('Select Lakehouse, Lakebase or Neo4j on Context Backend.')],
        });
    }

    function buildTeamItem(team, loaded, err) {
        const base = {
            id: 'team',
            label: 'Context access',
            required: false,
            href: '/settings?section=teams',
            actionLabel: 'Manage',
            adminOnly: true,
            inReadiness: false,
        };
        if (!loaded) {
            return Object.assign(base, { state: 'loading', shortStatus: 'Checking…', detailLines: [] });
        }
        if (err || !team) {
            return Object.assign(base, {
                state: 'warn',
                shortStatus: 'Unavailable',
                detailLines: [],
            });
        }
        const count = Array.isArray(team.members) ? team.members.length : 0;
        if (count > 0) {
            return Object.assign(base, {
                state: 'pass',
                shortStatus: count + ' ' + (count === 1 ? 'member' : 'members'),
                detailLines: [],
            });
        }
        return Object.assign(base, {
            state: 'warn',
            shortStatus: 'No members',
            detailLines: [esc('Assign reviewers in Settings -> Admin -> Teams.')],
        });
    }

    function stateIconHtml(st) {
        if (st === 'loading') {
            return '<span class="spinner-border spinner-border-sm review-checklist-spinner" role="status" aria-hidden="true"></span>';
        }
        if (st === 'pass') {
            return '<i class="bi bi-check-circle-fill review-check-icon-pass" aria-hidden="true"></i>';
        }
        if (st === 'warn') {
            return '<i class="bi bi-exclamation-triangle-fill review-check-icon-warn" aria-hidden="true"></i>';
        }
        return '<i class="bi bi-x-circle-fill review-check-icon-fail" aria-hidden="true"></i>';
    }

    function actionLinkHtml(item, cls) {
        if (!item.href || !item.actionLabel) return '';
        const gate = item.adminOnly ? ' data-requires-app="admin"' : '';
        return '<a class="' + cls + '" href="' + esc(item.href) + '"' + gate + '>' +
            esc(item.actionLabel) +
            '<i class="bi bi-arrow-right-short" aria-hidden="true"></i></a>';
    }

    function checklistRowHtml(item) {
        const reqTag = (item.required && item.state === 'fail')
            ? '<span class="review-required-tag">Required</span>'
            : '';
        const action = item.state !== 'pass' && item.state !== 'loading'
            ? actionLinkHtml(item, 'review-checklist-action')
            : '';
        return '<li class="review-checklist-row is-' + esc(item.state) + '">' +
            '<span class="review-checklist-icon">' + stateIconHtml(item.state) + '</span>' +
            '<span class="review-checklist-label">' + esc(item.label) + '</span>' +
            reqTag +
            '<span class="review-checklist-status">' + esc(item.shortStatus) + '</span>' +
            action +
            '</li>';
    }

    /**
     * Render the Draft stage checklist.
     * - DRAFT: progress bar + full scannable checklist.
     * - IN-REVIEW / PUBLISHED: collapsible summary so the active stage stays focused.
     */
    function renderDraftChecklist(state, status) {
        const items = computeItems(state);
        const total = items.length;
        const passed = items.filter((i) => i.state === 'pass').length;
        const loading = items.some((i) => i.state === 'loading');
        const upper = String(status || (state && state.detail && state.detail.status) || 'DRAFT').toUpperCase();
        const listHtml = '<ul class="review-checklist-list">' + items.map(checklistRowHtml).join('') + '</ul>';

        if (upper !== 'DRAFT') {
            const label = loading
                ? 'Checking readiness…'
                : passed + '/' + total + ' checks passed';
            return '<details class="review-draft-checklist-summary">' +
                '<summary class="review-checklist-summary-toggle">' +
                '<i class="bi bi-list-check me-1" aria-hidden="true"></i>' +
                '<span>' + esc(label) + '</span>' +
                '</summary>' +
                listHtml +
                '</details>';
        }

        const countText = loading ? 'Checking…' : passed + '/' + total + ' ready';
        const remainingReq = items.filter((i) => i.required && i.state === 'fail').length;
        const hint = !loading && remainingReq > 0
            ? '<span class="review-checklist-req-hint">' + remainingReq + ' required left</span>'
            : '';

        return '<div class="review-draft-checklist">' +
            '<div class="review-checklist-head">' +
            '<span class="review-checklist-count">' + esc(countText) + '</span>' +
            hint +
            '</div>' +
            '<progress class="review-checklist-progress" value="' + passed + '" max="' + Math.max(1, total) + '" aria-label="Draft readiness progress"></progress>' +
            listHtml +
            '</div>';
    }

    /**
     * Render the detailed Consistency checks card body with concrete missing
     * items and direct modify/add links.
     */
    function renderReadinessDetails(state) {
        const items = computeItems(state).filter((i) => i.inReadiness);
        if (!items.length) {
            return '<div class="text-muted small">No consistency checks available.</div>';
        }
        return '<div class="review-readiness-list">' +
            items.map((item) => {
                const detailsHtml = item.detailLines && item.detailLines.length
                    ? '<ul class="review-readiness-details">' +
                      item.detailLines.map((line) => '<li>' + line + '</li>').join('') +
                      '</ul>'
                    : '';
                return '<div class="review-readiness-item is-' + esc(item.state) + '">' +
                    '<div class="review-readiness-item-head">' +
                    '<span class="review-readiness-item-title">' +
                    stateIconHtml(item.state) +
                    '<span class="fw-medium">' + esc(item.label) + '</span>' +
                    '<span class="review-readiness-item-status">' + esc(item.shortStatus) + '</span>' +
                    '</span>' +
                    actionLinkHtml(item, 'review-readiness-action') +
                    '</div>' +
                    detailsHtml +
                    '</div>';
            }).join('') +
            '</div>';
    }

    window.ReviewChecklist = {
        computeItems,
        renderDraftChecklist,
        renderReadinessDetails,
    };
})();
