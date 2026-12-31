/**
 * Context → Validation (review workflow)
 *
 * Business-user-oriented validation workspace for the loaded domain
 * version: a soft consistency-check summary, reviewer sign-off panel
 * (quorum-gated publish), and the full audit trail.
 *
 * Progressive load: the page paints a per-section skeleton immediately,
 * then fills actions / lifecycle / timeline / readiness / team as each
 * fetch resolves (same pattern as Context → General).
 *
 * Data sources:
 *   GET  /domain/version-status        -> loaded folder + version + status
 *   GET  /review/{folder}/{version}    -> review state + actions + events
 *   GET  /validate/detailed            -> soft readiness summary
 *   POST /review/{folder}/{version}/{submit|signoff|publish|reopen}
 */
(function () {
    'use strict';

    const state = {
        folder: '',
        version: '',
        detail: null,
        overview: null,
        overviewLoaded: false,
        overviewError: false,
        graph: null,
        graphLoaded: false,
        graphError: false,
        team: null,
        teamLoaded: false,
        teamError: false,
    };

    function resetSliceState() {
        state.detail = null;
        state.overview = null;
        state.overviewLoaded = false;
        state.overviewError = false;
        state.graph = null;
        state.graphLoaded = false;
        state.graphError = false;
        state.team = null;
        state.teamLoaded = false;
        state.teamError = false;
    }

    function refreshChecklistViews() {
        if (!window.ReviewChecklist) return;
        const draftSlot = document.getElementById('reviewDraftChecklistSlot');
        if (draftSlot && state.detail) {
            draftSlot.innerHTML = window.ReviewChecklist.renderDraftChecklist(
                state,
                state.detail.status
            );
        }
        const readyEl = document.getElementById('reviewReadiness');
        if (readyEl && (state.overviewLoaded || state.graphLoaded)) {
            readyEl.innerHTML = window.ReviewChecklist.renderReadinessDetails(state);
        }
    }

    window.loadDomainReview = loadReview;

    // ---- Page tabs (Workflow | Objects | Audit) -------------------------
    // The Objects tab loads itself (domain-review-objects.js). The header
    // Refresh reloads the review status, so it is hidden on Objects.

    const REVIEW_TABS = {
        workflow: 'reviewTabWorkflowBtn',
        objects: 'reviewTabObjectsBtn',
        audit: 'reviewTabAuditBtn',
    };

    function normalizeReviewTab(tab) {
        return Object.prototype.hasOwnProperty.call(REVIEW_TABS, tab) ? tab : 'workflow';
    }

    function syncReviewTab(tab) {
        const name = normalizeReviewTab(tab);
        document.getElementById('btnRefreshReview')?.classList.toggle('d-none', name === 'objects');
        const url = new URL(window.location.href);
        if (url.searchParams.get('section') === 'review' && url.searchParams.get('tab') !== name) {
            url.searchParams.set('tab', name);
            window.history.replaceState(window.history.state, '', url);
        }
    }

    function showReviewTab(tab) {
        const name = normalizeReviewTab(tab);
        const btn = document.getElementById(REVIEW_TABS[name]);
        if (btn && typeof bootstrap !== 'undefined' && bootstrap.Tab) {
            try { bootstrap.Tab.getOrCreateInstance(btn).show(); } catch (_) { /* noop */ }
        }
        syncReviewTab(name);
    }

    function initReviewTabs() {
        if (!document.getElementById('reviewPageTabs')) return;
        Object.entries(REVIEW_TABS).forEach(([name, id]) => {
            document.getElementById(id)?.addEventListener(
                'shown.bs.tab', () => syncReviewTab(name)
            );
        });
    }

    document.addEventListener('sidebarSectionChanged', (e) => {
        if (e.detail && e.detail.section === 'review') {
            showReviewTab(new URLSearchParams(window.location.search).get('tab'));
        }
    });

    document.addEventListener('DOMContentLoaded', () => {
        document.getElementById('btnRefreshReview')?.addEventListener(
            'click', loadReview
        );
        initReviewTabs();
        const params = new URLSearchParams(window.location.search);
        if (params.get('section') === 'review'
                || document.getElementById('review-section')?.classList.contains('active')) {
            showReviewTab(params.get('tab'));
        }
    });

    function slotSpinner(text) {
        return '<div class="d-flex align-items-center justify-content-center gap-2 py-3 text-muted small" role="status" aria-live="polite">' +
            '<span class="spinner-border spinner-border-sm text-primary" aria-hidden="true"></span>' +
            '<span>' + escapeHtml(text) + '</span></div>';
    }

    function paintReviewSkeleton() {
        const life = document.getElementById('reviewLifecycleSlot');
        const ready = document.getElementById('reviewReadiness');
        const team = document.getElementById('reviewTeam');
        const timeline = document.getElementById('reviewTimelineSlot');
        const ext = document.getElementById('reviewExternalContextsSlot');
        clearReviewActions();
        if (life) {
            life.innerHTML =
                '<div class="card review-card review-flow-card mb-0"><div class="card-body">' +
                '<h6 class="card-title"><i class="bi bi-diagram-3 me-2"></i>Lifecycle</h6>' +
                slotSpinner('Loading lifecycle…') +
                '</div></div>';
        }
        if (ready) ready.innerHTML = slotSpinner('Checking…');
        if (team) team.innerHTML = slotSpinner('Loading members…');
        if (timeline) timeline.innerHTML = slotSpinner('Loading audit trail…');
        if (ext) ext.innerHTML = slotSpinner('Checking external contexts…');
    }

    function clearReviewActions() {
        const actions = document.getElementById('reviewActions');
        if (actions) actions.innerHTML = '';
    }

    function showReviewError(message) {
        clearReviewActions();
        const life = document.getElementById('reviewLifecycleSlot');
        if (life) {
            life.innerHTML =
                '<div class="alert alert-danger small mb-0">' + escapeHtml(message) + '</div>';
        }
    }

    function paintLifecyclePreview(status) {
        const life = document.getElementById('reviewLifecycleSlot');
        if (life) life.innerHTML = lifecycleDiagram(lifecyclePreview(status));
    }

    async function loadReview() {
        const body = document.getElementById('reviewBody');
        if (!body) return;
        resetSliceState();
        paintReviewSkeleton();

        try {
            const vsFetcher = (typeof fetchOnce === 'function')
                ? fetchOnce('/domain/version-status')
                : fetch('/domain/version-status', { credentials: 'same-origin' }).then(r => r.json());
            const vs = await vsFetcher;
            state.folder = vs.domain_folder || '';
            state.version = vs.version || '';

            if (!state.folder || !vs.has_registry) {
                showNotSavedMessage();
                return;
            }

            // Optimistic first paint: the lifecycle stage is already known from
            // version-status, so show it now; the full review detail replaces it.
            paintLifecyclePreview(vs.status);

            // Review detail + readiness + team in parallel once we know the scope.
            // Each filler owns its slot errors so one failure does not blank the others.
            await Promise.all([
                loadReviewDetail().catch((err) => {
                    console.error('loadReviewDetail error:', err);
                    const timeline = document.getElementById('reviewTimelineSlot');
                    showReviewError('Network error: ' + String(err));
                    if (timeline) {
                        timeline.innerHTML =
                            '<div class="text-muted small">Audit trail unavailable.</div>';
                    }
                }),
                loadReadiness(),
                loadTeam(),
            ]);
        } catch (err) {
            console.error('loadReview error:', err);
            showNotification('Could not load review status: ' + err.message, 'error');
            showReviewError('Network error: ' + String(err));
        }
    }

    function showNotSavedMessage() {
        const msg =
            '<div class="alert alert-info small mb-0">' +
            '<i class="bi bi-info-circle me-1"></i>' +
            'Save this context to the registry to start the review workflow.' +
            '</div>';
        const life = document.getElementById('reviewLifecycleSlot');
        const ready = document.getElementById('reviewReadiness');
        const team = document.getElementById('reviewTeam');
        const timeline = document.getElementById('reviewTimelineSlot');
        const ext = document.getElementById('reviewExternalContextsSlot');
        clearReviewActions();
        if (life) life.innerHTML = msg;
        if (ready) ready.innerHTML = '<div class="text-muted small">Unavailable until the context is saved.</div>';
        if (team) team.innerHTML = '<div class="text-muted small">Unavailable until the context is saved.</div>';
        if (timeline) timeline.innerHTML = '<div class="text-muted small">No activity yet.</div>';
        if (ext) ext.innerHTML = '<div class="text-muted small">Unavailable until the context is saved.</div>';
    }

    async function loadReviewDetail() {
        const detail = await (await fetch(
            '/review/' + encodeURIComponent(state.folder) + '/' +
            encodeURIComponent(state.version),
            { credentials: 'same-origin' }
        )).json();

        if (!detail.success) {
            const timeline = document.getElementById('reviewTimelineSlot');
            showReviewError(detail.message || 'Failed to load review status');
            if (timeline) {
                timeline.innerHTML =
                    '<div class="text-muted small">Audit trail unavailable.</div>';
            }
            return;
        }
        state.detail = detail;
        render(detail);
    }

    function render(d) {
        const life = document.getElementById('reviewLifecycleSlot');
        const timeline = document.getElementById('reviewTimelineSlot');
        renderReviewActions(d);
        if (life) life.innerHTML = lifecycleDiagram(d);
        if (timeline) {
            timeline.innerHTML = timelineContent(d);
            wireTimelineDetails();
        }
        renderExternalContexts(d);
        wireActions(d);
        refreshChecklistViews();
        if (window.ReviewServe) {
            ReviewServe.render(d, {
                folder: state.folder,
                version: state.version,
                reload: loadReview,
                settle: () => window.location.reload(),
            });
        }
    }

    function renderExternalContexts(d) {
        const slot = document.getElementById('reviewExternalContextsSlot');
        if (!slot) return;
        const deps = Array.isArray(d.virtual_entity_dependencies)
            ? d.virtual_entity_dependencies
            : [];
        if (!deps.length) {
            slot.innerHTML =
                '<div class="text-muted small">' +
                '<i class="bi bi-check-circle me-1"></i>' +
                'No external contexts referenced via virtual entities in this version.' +
                '</div>';
            return;
        }
        const groups = new Map();
        deps.forEach((dep) => {
            const key = (dep.source_domain || '') + '::' + (dep.source_version || '');
            if (!groups.has(key)) {
                groups.set(key, {
                    source_domain: dep.source_domain || '',
                    source_version: dep.source_version || '',
                    status: dep.status || 'UNKNOWN',
                    is_published: !!dep.is_published,
                    entities: [],
                });
            }
            if (dep.entity) groups.get(key).entities.push(dep.entity);
        });
        const rows = Array.from(groups.values()).map((g) => {
            const ctxLabel = g.source_version
                ? '<span data-i18n-skip>' + escapeHtml(g.source_domain) + '</span> <span class="text-muted">v' + escapeHtml(g.source_version) + '</span>'
                : '<span data-i18n-skip>' + escapeHtml(g.source_domain) + '</span>';
            const badge = g.is_published
                ? '<span class="badge border bg-success-subtle text-success-emphasis border-success">' +
                  '<i class="bi bi-check-circle-fill me-1"></i>Published</span>'
                : '<span class="badge border bg-danger-subtle text-danger-emphasis border-danger">' +
                  '<i class="bi bi-exclamation-triangle-fill me-1"></i>' +
                  escapeHtml(g.status) + ' (Not published)</span>';
            const entitiesHtml = g.entities.length
                ? '<div class="text-muted small mt-1">Virtual entities: ' +
                  g.entities.map((e) => '<code>' + escapeHtml(e) + '</code>').join(', ') +
                  '</div>'
                : '';
            const actionHintHtml = !g.is_published
                ? '<div class="small text-muted mt-1">' +
                  'Publish this context version before publishing here &middot; ' +
                  '<a class="text-decoration-none" href="/ontology/?section=semantic">' +
                  'Inspect virtual entities<i class="bi bi-arrow-right-short" aria-hidden="true"></i></a>' +
                  '</div>'
                : '';
            return '<div class="d-flex justify-content-between align-items-start gap-2 py-2 border-bottom">' +
                '<div><div class="fw-medium small">' + ctxLabel + '</div>' + entitiesHtml + actionHintHtml + '</div>' +
                '<div class="flex-shrink-0">' + badge + '</div>' +
                '</div>';
        }).join('');
        slot.innerHTML = '<div class="review-external-contexts-list">' + rows + '</div>';
    }

    /* ── Header actions (primary CTA sits right-most, above the tabs) ── */
    function renderReviewActions(d) {
        const actions = document.getElementById('reviewActions');
        if (actions) actions.innerHTML = actionButtons(d).join('');
    }

    /* ── Lifecycle diagram ─────────────────────────── */

    /**
     * Preview model built from GET /domain/version-status alone. The lifecycle
     * stage is known immediately; sign-offs, actors and quorum are not, so the
     * footers render as "Loading details…" until the review detail arrives.
     */
    function lifecyclePreview(status) {
        return {
            status: (status || 'DRAFT').toUpperCase(),
            pending: true,
            events: [],
            approvers: [],
            approvals: 0,
            quorum: 0,
            quorum_met: false,
        };
    }

    function lifecycleDiagram(d) {
        const status = (d.status || 'DRAFT').toUpperCase();
        const pending = !!d.pending;
        const order = ['DRAFT', 'IN-REVIEW', 'PUBLISHED'];
        const curIdx = order.indexOf(status);
        const ev = d.events || [];
        const submitter = lastActorFor(ev, ['submitted']);
        const publisher = lastActorFor(ev, ['published']);
        const back = latestEventFor(ev, ['changes_requested', 'reopened']);
        const approvers = d.approvers || [];
        const loadingFooter = mutedLine('Loading details…');

        const stateOf = (i) =>
            i < curIdx ? 'done' : (i === curIdx ? 'current' : 'todo');

        // Draft: who (if anyone) last sent it back here + Draft readiness checklist.
        let draftFooter;
        if (pending) {
            draftFooter = loadingFooter;
        } else {
            const backLine = (status === 'DRAFT' && back && back.actor)
                ? peopleLine(
                    back.action === 'changes_requested'
                        ? 'Changes requested by' : 'Sent back by',
                    [back.actor])
                : '';
            const checklistHtml = window.ReviewChecklist
                ? window.ReviewChecklist.renderDraftChecklist(state, status)
                : mutedLine('Editable working copy');
            draftFooter = backLine + '<div id="reviewDraftChecklistSlot">' + checklistHtml + '</div>';
        }

        // In Review: submitter + sign-offs collected + remaining publish gates.
        let irFooter;
        if (pending) {
            irFooter = loadingFooter;
        } else {
            irFooter = '';
            if (submitter) irFooter += peopleLine('Submitted by', [submitter]);
            irFooter += approvers.length
                ? peopleLine(
                    'Signed off (' + d.approvals + '/' + d.quorum + ')', approvers)
                : mutedLine('Awaiting sign-off (0/' + d.quorum + ')');
            if (status === 'IN-REVIEW') {
                irFooter += progressBar(d);
                const remaining = Math.max(0, (Number(d.quorum) || 0) - (Number(d.approvals) || 0));
                if (remaining > 0) {
                    irFooter += '<div class="review-stage-hint">' +
                        '<i class="bi bi-hourglass-split" aria-hidden="true"></i>' +
                        '<span>' + remaining + ' more sign-off' + (remaining > 1 ? 's' : '') + ' needed</span>' +
                        '</div>';
                } else {
                    irFooter += '<div class="review-stage-hint is-success">' +
                        '<i class="bi bi-check-circle-fill" aria-hidden="true"></i>' +
                        '<span>Quorum met — ready to publish</span>' +
                        '</div>';
                }
                const unpubExt = (d.virtual_entity_dependencies || []).filter((x) => !x.is_published).length;
                if (unpubExt > 0) {
                    irFooter += '<div class="review-stage-hint is-danger">' +
                        '<i class="bi bi-exclamation-octagon-fill" aria-hidden="true"></i>' +
                        '<span>' + unpubExt + ' unpublished external context' + (unpubExt > 1 ? 's' : '') + '</span>' +
                        '</div>';
                }
            }
        }
        const irDesc = pending
            ? 'Sign-off required'
            : d.quorum + ' sign-off' + (d.quorum > 1 ? 's' : '') + ' required';

        // Published: who pushed it live + live serve status.
        let pubFooter;
        if (pending) {
            pubFooter = loadingFooter;
        } else {
            pubFooter = publisher
                ? peopleLine('Published by', [publisher])
                : mutedLine('Not yet published');
            if (status === 'PUBLISHED') {
                const serve = d.serve || {};
                if (String(d.build_mode || '').toLowerCase() === 'none') {
                    pubFooter += '<div class="review-stage-hint is-success">' +
                        '<i class="bi bi-check-circle-fill" aria-hidden="true"></i>' +
                        '<span>Ontology only (no graph to serve)</span></div>';
                } else if (serve.stale) {
                    pubFooter += '<div class="review-stage-hint is-danger">' +
                        '<i class="bi bi-exclamation-triangle-fill" aria-hidden="true"></i>' +
                        '<span>Serve interrupted — refresh required</span></div>';
                } else if (serve.status === 'online') {
                    pubFooter += '<div class="review-stage-hint is-success">' +
                        '<i class="bi bi-broadcast" aria-hidden="true"></i>' +
                        '<span>Served graph online</span></div>';
                } else if (serve.status === 'serving') {
                    pubFooter += '<div class="review-stage-hint">' +
                        '<i class="bi bi-hourglass-split" aria-hidden="true"></i>' +
                        '<span>Serving graph…</span></div>';
                } else if (serve.status === 'failed' || serve.error) {
                    pubFooter += '<div class="review-stage-hint is-danger">' +
                        '<i class="bi bi-x-octagon-fill" aria-hidden="true"></i>' +
                        '<span>Serve failed — see Serve card</span></div>';
                }
            }
        }

        const boxes =
            stageBox({
                state: stateOf(0), tone: 'draft', icon: 'pencil',
                label: 'Draft',
                desc: 'Author edits the model', footer: draftFooter,
            }) +
            flowArrow('Submit', curIdx >= 1) +
            stageBox({
                state: stateOf(1), tone: 'inreview', icon: 'eye',
                label: 'In Review',
                desc: irDesc,
                footer: irFooter,
            }) +
            flowArrow('Publish', curIdx >= 2) +
            stageBox({
                state: stateOf(2), tone: 'published', icon: 'broadcast',
                label: 'Published',
                desc: 'Live on API / MCP', footer: pubFooter,
            });

        const notes = pending ? [] : actionNotes(d);
        const notesHtml = notes.length
            ? '<div class="review-action-notes d-flex flex-column gap-2 mt-3">' +
              notes.join('') + '</div>'
            : '';
        return '<div class="card review-card review-flow-card mb-0">' +
            '<div class="card-body">' +
            '<h6 class="card-title"><i class="bi bi-diagram-3 me-2"></i>' +
            'Lifecycle</h6>' +
            '<div class="review-flow">' + boxes + '</div>' +
            notesHtml +
            '<div class="review-flow-note text-muted small mt-2">' +
            '<i class="bi bi-arrow-return-left me-1"></i>' +
            'An administrator can send an In&nbsp;Review or Published version ' +
            'back to Draft.</div></div></div>';
    }

    function stageBox(cfg) {
        const badge = cfg.state === 'done'
            ? '<span class="review-stage-badge"><i class="bi bi-check-lg"></i></span>'
            : (cfg.state === 'current'
                ? '<span class="review-stage-badge"><i class="bi bi-record-fill"></i></span>'
                : '');
        return '<div class="review-stage is-' + cfg.state +
            ' tone-' + cfg.tone + '">' +
            badge +
            '<div class="review-stage-head">' +
            '<span class="review-stage-icon"><i class="bi bi-' + cfg.icon +
            '"></i></span>' +
            '<span class="review-stage-label">' + escapeHtml(cfg.label) +
            '</span>' +
            (cfg.state === 'current'
                ? '<span class="review-stage-now">you are here</span>' : '') +
            '</div>' +
            '<div class="review-stage-desc">' + escapeHtml(cfg.desc) + '</div>' +
            '<div class="review-stage-foot">' + cfg.footer + '</div>' +
            '</div>';
    }

    function flowArrow(label, active) {
        return '<div class="review-arrow' + (active ? ' is-active' : '') + '">' +
            '<i class="bi bi-arrow-right"></i>' +
            '<span class="review-arrow-label">' + escapeHtml(label) + '</span>' +
            '</div>';
    }

    function progressBar(d) {
        const pct = d.quorum > 0
            ? Math.min(100, Math.round((d.approvals / d.quorum) * 100))
            : 0;
        return '<div class="review-progress mt-1">' +
            '<div class="progress" style="height:6px;">' +
            '<div class="progress-bar ' +
            (d.quorum_met ? 'bg-success' : 'bg-warning') +
            '" style="width:' + pct + '%"></div></div></div>';
    }

    function peopleLine(label, emails) {
        return '<div class="review-stage-line">' +
            '<div class="review-stage-line-label">' + escapeHtml(label) +
            '</div><div class="review-people">' +
            emails.map(personChip).join('') + '</div></div>';
    }

    function mutedLine(text) {
        return '<div class="review-stage-line">' +
            '<span class="review-stage-muted">' + escapeHtml(text) +
            '</span></div>';
    }

    function personChip(email) {
        const e = email || '';
        if (!e) {
            return '<span class="review-person" title="unknown user">' +
                '<span class="review-avatar review-avatar-muted">?</span>' +
                '<span class="review-person-name text-muted">unknown</span>' +
                '</span>';
        }
        return '<span class="review-person" title="' + escapeHtml(e) + '">' +
            '<span class="review-avatar">' + escapeHtml(initialsOf(e)) +
            '</span><span class="review-person-name">' +
            escapeHtml(shortName(e)) + '</span></span>';
    }

    function initialsOf(email) {
        const local = String(email).split('@')[0] || '';
        const parts = local.split(/[._-]+/).filter(Boolean);
        const letters = parts.length >= 2
            ? parts[0][0] + parts[1][0]
            : local.slice(0, 2);
        return letters.toUpperCase();
    }

    function shortName(email) {
        return String(email).split('@')[0] || email;
    }

    function lastActorFor(ev, actions) {
        const e = latestEventFor(ev, actions);
        return e ? (e.actor || '') : '';
    }

    function latestEventFor(ev, actions) {
        for (let i = ev.length - 1; i >= 0; i--) {
            if (actions.indexOf(ev[i].action) !== -1) return ev[i];
        }
        return null;
    }

    /* ── Consistency checks (soft) ─────────────────── */
    async function loadReadiness() {
        const el = document.getElementById('reviewReadiness');
        if (!el) return;
        el.innerHTML = slotSpinner('Checking…');
        try {
            const d = await (await fetch('/validate/detailed?parts=overview', {
                credentials: 'same-origin',
            })).json();
            state.overview = d;
            state.overviewLoaded = true;
            state.overviewError = false;
            refreshChecklistViews();

            fetch('/validate/detailed?parts=graph', { credentials: 'same-origin' })
                .then(r => r.json())
                .then(gd => {
                    state.graph = gd || {};
                    state.graphLoaded = true;
                    state.graphError = false;
                    refreshChecklistViews();
                })
                .catch(() => {
                    state.graph = null;
                    state.graphLoaded = true;
                    state.graphError = true;
                    refreshChecklistViews();
                });
        } catch (err) {
            state.overview = null;
            state.overviewLoaded = true;
            state.overviewError = true;
            state.graphLoaded = true;
            state.graphError = true;
            refreshChecklistViews();
            el.innerHTML = '<div class="text-muted small">Readiness unavailable.</div>';
        }
    }

    /* ── Context access (who can view / edit / build) ───── */
    const ROLE_META = {
        builder: {
            label: 'Builder', icon: 'tools',
            cls: 'bg-primary-subtle text-primary-emphasis border-primary',
            desc: 'Can edit, initialize and publish',
        },
        editor: {
            label: 'Editor', icon: 'pencil-square',
            cls: 'bg-info-subtle text-info-emphasis border-info',
            desc: 'Can edit the model',
        },
        viewer: {
            label: 'Viewer', icon: 'eye',
            cls: 'bg-secondary-subtle text-secondary-emphasis border-secondary',
            desc: 'Read-only access',
        },
    };
    const ROLE_ORDER = ['builder', 'editor', 'viewer'];

    async function loadTeam() {
        const el = document.getElementById('reviewTeam');
        if (!el) return;
        el.innerHTML = slotSpinner('Loading members…');
        try {
            const d = await (await fetch(
                '/review/' + encodeURIComponent(state.folder) + '/' +
                encodeURIComponent(state.version) + '/team',
                { credentials: 'same-origin' }
            )).json();
            const members = (d && d.members) || [];
            state.team = { members };
            state.teamLoaded = true;
            state.teamError = false;
            refreshChecklistViews();
            const manageLink =
                '<div class="mt-3" data-requires-app="admin">' +
                '<a class="btn btn-sm btn-outline-secondary" href="/settings?section=teams">' +
                '<i class="bi bi-people me-1" aria-hidden="true"></i>Manage team</a></div>';
            if (!members.length) {
                el.innerHTML = '<div class="text-muted small">' +
                    'No members assigned yet — only administrators can ' +
                    'access this context.</div>' + manageLink;
                return;
            }
            const byRole = {};
            members.forEach((m) => {
                (byRole[m.role] = byRole[m.role] || []).push(m);
            });
            el.innerHTML = ROLE_ORDER
                .filter((r) => byRole[r] && byRole[r].length)
                .map((r) => roleGroup(r, byRole[r]))
                .join('') + manageLink;
        } catch (err) {
            state.team = null;
            state.teamLoaded = true;
            state.teamError = true;
            refreshChecklistViews();
            el.innerHTML =
                '<div class="text-muted small">Member list unavailable.</div>';
        }
    }

    function roleGroup(role, members) {
        const meta = ROLE_META[role] || {
            label: role, icon: 'person', cls: 'bg-light text-dark border',
            desc: '',
        };
        return '<div class="review-role-group mb-3">' +
            '<div class="review-role-head d-flex align-items-center gap-2 mb-1">' +
            '<span class="badge border ' + meta.cls + '">' +
            '<i class="bi bi-' + meta.icon + ' me-1"></i>' +
            escapeHtml(meta.label) + '</span>' +
            '<span class="text-muted small">' + escapeHtml(meta.desc) +
            ' &middot; ' + members.length + '</span></div>' +
            '<div class="review-people">' +
            members.map(memberChip).join('') + '</div></div>';
    }

    function memberChip(m) {
        const name = m.display_name || m.principal || '';
        const principal = m.principal || name;
        const avatar = m.principal_type === 'group'
            ? '<span class="review-avatar review-avatar-group">' +
              '<i class="bi bi-people-fill"></i></span>'
            : '<span class="review-avatar">' +
              escapeHtml(initialsOf(principal)) + '</span>';
        return '<span class="review-person" title="' + escapeHtml(principal) +
            '">' + avatar + '<span class="review-person-name">' +
            escapeHtml(shortName(name)) + '</span></span>';
    }

    /* ── Actions (surfaced in the header) ──────────── */
    function actionButtons(d) {
        const a = d.actions || {};
        const serving = Boolean(d.serve && d.serve.status === 'serving' && d.serve.active);
        const buttons = [];
        // Secondary actions first: the filled primary CTA stays right-most.
        if (a.can_reopen) {
            buttons.push(btn('reopen', 'btn-outline-secondary',
                'arrow-counterclockwise', 'Back to Draft', serving));
        }
        if (a.can_request_changes) {
            buttons.push(btn('request_changes', 'btn-outline-danger',
                'arrow-counterclockwise', 'Request changes', serving));
        }
        if (a.can_approve) {
            buttons.push(btn('approve', 'btn-outline-success', 'hand-thumbs-up', 'Approve', serving));
        }
        if (a.can_submit) {
            buttons.push(btn('submit', 'btn-primary', 'eye', 'Submit for review', serving));
        }
        if (a.can_publish && d.publish_override) {
            buttons.push(btn('publish', 'btn-primary', 'broadcast',
                'Publish (override quorum)', serving));
        } else if (a.can_publish) {
            buttons.push(btn('publish', 'btn-primary', 'broadcast', 'Publish', serving));
        }
        if (a.can_serve_refresh) {
            buttons.push(btn('serve_refresh', 'btn-primary', 'arrow-repeat', 'Refresh Backend', serving));
        }
        return buttons;
    }

    function actionNotes(d) {
        const a = d.actions || {};
        const notes = [];
        if (a.can_submit === false && d.status === 'DRAFT' &&
            a.submit_blocked_reason) {
            notes.push('<div class="alert alert-warning small mb-0 py-2">' +
                '<i class="bi bi-exclamation-triangle me-1"></i>' +
                escapeHtml(a.submit_blocked_reason) + '</div>');
        }
        if (d.already_approved && d.status === 'IN-REVIEW') {
            notes.push('<div class="alert alert-success small mb-0 py-2">' +
                '<i class="bi bi-check-circle me-1"></i>' +
                'You have signed off on this version.</div>');
        }
        if (a.can_publish && d.publish_override) {
            notes.push('<div class="alert alert-warning small mb-0 py-2">' +
                '<i class="bi bi-shield-exclamation me-1"></i>' +
                'Admin override: only ' + d.approvals + ' of ' + d.quorum +
                ' sign-off(s) collected. Publishing will bypass the quorum.</div>');
        }
        if (d.status === 'IN-REVIEW' && !a.can_publish && !d.quorum_met && !a.publish_blocked_reason) {
            notes.push('<div class="text-muted small">' +
                'Publishing unlocks once ' + d.quorum +
                ' sign-off(s) are collected.</div>');
        }
        if ((d.status === 'IN-REVIEW' || d.status === 'DRAFT') && a.publish_blocked_reason) {
            const unpublished = (d.virtual_entity_dependencies || []).filter((x) => !x.is_published);
            const itemsHtml = unpublished.length
                ? '<ul class="mb-1 mt-1 ps-3">' + unpublished.map((u) => {
                    const ctx = u.source_version
                        ? u.source_domain + ' v' + u.source_version
                        : (u.source_domain || '');
                    const st = u.status || 'UNPUBLISHED';
                    return '<li><strong>' + escapeHtml(u.entity || '') +
                        '</strong> &mdash; from <strong>' + escapeHtml(ctx) +
                        '</strong> (' + escapeHtml(st) + ')</li>';
                }).join('') + '</ul>'
                : '';
            const alertCls = d.status === 'IN-REVIEW' ? 'alert-danger' : 'alert-warning';
            const heading = d.status === 'IN-REVIEW'
                ? 'Publishing is blocked &mdash; unpublished external context(s)'
                : 'Unpublished external context(s) &mdash; will block publishing';
            notes.push(
                '<div class="alert ' + alertCls + ' small mb-0 py-2" id="reviewPublishBlockedNote">' +
                '<div class="fw-semibold mb-1">' +
                '<i class="bi bi-exclamation-octagon-fill me-1"></i>' +
                heading + '</div>' +
                '<div>' + escapeHtml(a.publish_blocked_reason) + '</div>' +
                itemsHtml +
                '</div>'
            );
        }
        if ((d.status === 'PUBLISHED' || d.status === 'IN-REVIEW') &&
            a.reopen_blocked_reason) {
            const consumers = Array.isArray(d.shared_entity_consumers)
                ? d.shared_entity_consumers
                : [];
            const itemsHtml = consumers.length
                ? '<ul class="mb-1 mt-1 ps-3">' + consumers.map((c) => {
                    const ctx = c.consumer_version
                        ? c.consumer_domain + ' v' + c.consumer_version
                        : (c.consumer_domain || '');
                    return '<li><strong>' + escapeHtml(c.entity || '') +
                        '</strong> &mdash; used as virtual entity in <strong>' +
                        escapeHtml(ctx) + '</strong></li>';
                }).join('') + '</ul>'
                : '';
            notes.push(
                '<div class="alert alert-warning small mb-0 py-2" id="reviewReopenBlockedNote">' +
                '<div class="fw-semibold mb-1">' +
                '<i class="bi bi-lock-fill me-1"></i>' +
                'Back to Draft is disabled (even for administrators)</div>' +
                '<div>' + escapeHtml(a.reopen_blocked_reason) + '</div>' +
                itemsHtml +
                '</div>'
            );
        }
        return notes;
    }

    function btn(action, cls, icon, label, disabled) {
        const attrs = disabled
            ? ' disabled title="Unavailable while serving is in progress"'
            : '';
        return '<button type="button" class="btn btn-sm ' + cls + '" ' +
            'data-review-action="' + action + '"' + attrs + '>' +
            '<i class="bi bi-' + icon + ' me-1"></i>' + escapeHtml(label) + '</button>';
    }

    function wireActions() {
        document.querySelectorAll('[data-review-action]').forEach((b) => {
            b.addEventListener('click', () => onAction(b.dataset.reviewAction));
        });
    }

    async function onAction(action) {
        if (action === 'serve_refresh') {
            if (window.ReviewServe && typeof window.ReviewServe.refresh === 'function') {
                await window.ReviewServe.refresh();
            }
            return;
        }
        if (action === 'approve') {
            const r = await ReviewModals.promptComment({
                title: 'Approve version', confirmText: 'Approve',
                confirmClass: 'btn-success', icon: 'hand-thumbs-up',
                message: 'Record your sign-off on v' + escapeHtml(state.version) +
                    '. This counts toward the publish quorum.',
            });
            if (r.confirmed) {
                // Approve does not change the lifecycle status.
                await postAction('signoff',
                    { decision: 'approve', comment: r.comment }, false);
            }
            return;
        }
        if (action === 'request_changes') {
            const r = await ReviewModals.promptComment({
                title: 'Request changes', confirmText: 'Request changes',
                confirmClass: 'btn-danger', icon: 'arrow-counterclockwise',
                requireComment: true,
                message: 'Send v' + escapeHtml(state.version) +
                    ' back to Draft for changes. Tell the author what to fix.',
            });
            if (r.confirmed) {
                await postAction('signoff',
                    { decision: 'request_changes', comment: r.comment }, true);
            }
            return;
        }
        const dialogs = {
            submit: {
                title: 'Submit for review', confirmText: 'Submit', icon: 'eye',
                message: 'Submit v' + escapeHtml(state.version) +
                    ' for review? Editing locks until it returns to Draft.',
            },
            publish: {
                title: 'Publish version', confirmText: 'Publish', icon: 'broadcast',
                message: 'Publish v' + escapeHtml(state.version) +
                    '? The graph is served from the target chosen in the Serve card, ' +
                    'then the version becomes live on the API/MCP surface.',
            },
            reopen: {
                title: 'Back to Draft', confirmText: 'Back to Draft',
                icon: 'arrow-counterclockwise',
                message: 'Send v' + escapeHtml(state.version) +
                    ' back to Draft? This re-enables editing (admin only).',
            },
        };
        const dlg = dialogs[action];
        if (!dlg) return;
        const r = await ReviewModals.promptComment({
            title: dlg.title, message: dlg.message,
            confirmText: dlg.confirmText, confirmClass: 'btn-primary', icon: dlg.icon,
        });
        if (!r.confirmed) return;
        const payload = { comment: r.comment };
        await postAction(action, payload, true);
    }

    function setActionButtonsDisabled(disabled) {
        document.querySelectorAll('#reviewActions [data-review-action]').forEach((b) => {
            b.disabled = disabled;
        });
    }

    async function postAction(endpoint, payload, statusChanging) {
        setActionButtonsDisabled(true);
        try {
            const resp = await fetch(
                '/review/' + encodeURIComponent(state.folder) + '/' +
                encodeURIComponent(state.version) + '/' + endpoint,
                {
                    method: 'POST',
                    credentials: 'same-origin',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload || {}),
                }
            );
            const data = await resp.json();
            if (!resp.ok || !data.success) {
                setActionButtonsDisabled(false);
                showNotification(data.message || 'Action failed', 'error');
                return;
            }
            if (typeof fetchCachedInvalidate === 'function') {
                fetchCachedInvalidate('/navbar/state');
            }
            if (data.serve_task_id) {
                // A Lakebase / Neo4j Serve runs in the background: the version
                // only becomes Published when it succeeds.
                showNotification('Serving the graph…', 'info');
                loadReview();
                return;
            }
            showNotification('Done — version is now ' + (data.status || '') + '.', 'success');
            if (statusChanging) {
                // Status drives the edit-lock body class; reload to re-apply it.
                setTimeout(() => window.location.reload(), 700);
            } else {
                loadReview();
            }
        } catch (err) {
            setActionButtonsDisabled(false);
            showNotification('Error: ' + err.message, 'error');
        }
    }

    /* ── Audit timeline ────────────────────────────── */
    let _timelineServeEvents = [];

    function timelineContent(d) {
        _timelineServeEvents = [];
        const events = (d.events || []).slice().reverse(); // newest first
        const items = events.length
            ? events.map(timelineItem).join('')
            : '<div class="text-muted small">No activity yet.</div>';
        return '<div class="review-timeline">' + items + '</div>';
    }

    function wireTimelineDetails() {
        document.querySelectorAll('#reviewTimelineSlot button[data-serve-event-idx]').forEach((btn) => {
            btn.addEventListener('click', () => {
                const ev = _timelineServeEvents[Number(btn.dataset.serveEventIdx)];
                if (ev && typeof window.showServeDetailsObj === 'function') {
                    window.showServeDetailsObj(ev);
                }
            });
        });
    }

    function timelineServeMeta(meta) {
        if (!meta || typeof meta !== 'object') return '';
        const s = meta.serve;
        const parts = [];
        const backend = (s && s.backend) || meta.serve_backend || '';
        if (backend) parts.push('Backend: ' + backend + (s && s.mode ? ' (' + s.mode + ')' : ''));
        if (s && typeof s.triple_count === 'number') {
            parts.push('Triples: ' + s.triple_count.toLocaleString());
        }
        const rules = s && s.rules;
        if (rules && typeof rules === 'object') {
            const sel = Number(rules.rules_selected || 0);
            const inf = Number(rules.inferred_count || 0);
            const rem = Number(rules.removed_count || 0);
            if (sel > 0) {
                parts.push(
                    'Business rules: ' + sel + ' applied (+' + inf.toLocaleString() +
                    ' inferred, -' + rem.toLocaleString() + ' removed)'
                );
            } else {
                parts.push('Business rules: none');
            }
        }
        if (s && typeof s.companions_rebuilt === 'boolean') {
            parts.push('Search cache: ' + (s.companions_rebuilt ? 'rebuilt' : 'skipped'));
        }
        if (s && Number(s.duration_s) > 0) {
            const sec = Number(s.duration_s);
            parts.push('Duration: ' + (sec < 60 ? sec.toFixed(1) + 's' : Math.floor(sec / 60) + 'm ' + Math.round(sec % 60) + 's'));
        }
        if (!parts.length) return '';
        return '<div class="small text-muted mt-1">' +
            parts.map((p) => '<span class="badge text-bg-light border me-1 fw-normal">' + escapeHtml(p) + '</span>').join('') +
            '</div>';
    }

    function timelineItem(e) {
        const meta = ACTION_META[e.action] || { icon: 'dot', cls: 'text-muted', label: e.action };
        const transition = (e.from_status && e.to_status)
            ? '<span class="review-transition">' +
              escapeHtml(e.from_status) + ' &rarr; ' + escapeHtml(e.to_status) + '</span>'
            : '';
        const comment = e.comment
            ? '<div class="review-event-comment">' + escapeHtml(e.comment) + '</div>'
            : '';
        const serveMeta = timelineServeMeta(e.meta);
        let detailsBtn = '';
        if (e.meta && typeof e.meta === 'object' && e.meta.serve) {
            const idx = _timelineServeEvents.length;
            _timelineServeEvents.push(e);
            detailsBtn = ' <button type="button" class="btn btn-sm btn-outline-primary py-0 px-1 ms-1" ' +
                'data-serve-event-idx="' + idx + '" title="View publication details">' +
                '<i class="bi bi-eye"></i></button>';
        }
        return '<div class="review-event">' +
            '<span class="review-event-icon ' + meta.cls + '">' +
            '<i class="bi bi-' + meta.icon + '"></i></span>' +
            '<div class="review-event-body">' +
            '<div class="review-event-head">' +
            '<span class="fw-medium">' + escapeHtml(meta.label) + '</span> ' +
            transition +
            '<span class="review-event-time">' + formatTime(e.created_at) + detailsBtn + '</span>' +
            '</div>' +
            '<div class="review-event-actor small text-muted">' +
            escapeHtml(e.actor || 'unknown') + '</div>' +
            comment + serveMeta + '</div></div>';
    }

    const ACTION_META = {
        submitted: { icon: 'eye', cls: 'text-info', label: 'Submitted for review' },
        approved: { icon: 'hand-thumbs-up', cls: 'text-success', label: 'Approved' },
        changes_requested: { icon: 'arrow-counterclockwise', cls: 'text-danger', label: 'Changes requested' },
        published: { icon: 'broadcast', cls: 'text-success', label: 'Published' },
        reopened: { icon: 'unlock', cls: 'text-secondary', label: 'Reopened' },
        commented: { icon: 'chat-left-text', cls: 'text-muted', label: 'Comment' },
    };

    /* ── Helpers ───────────────────────────────────── */
    function formatTime(iso) {
        if (!iso) return '';
        return '<span class="text-muted small">' +
            escapeHtml(formatDateTime(iso)) + '</span>';
    }

})();
