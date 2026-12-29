/**
 * OntoBricks - ontology-entity-import.js
 * Studio "Add Entity": create an entity from scratch, after checking that its name is
 * free here and in the other registry contexts; reuse a class already in this ontology
 * through OntologyTermPicker (its IRI is kept); reuse an entity of another context, as a
 * copy or a virtual link (with its relationships); or copy terms of a standard vocabulary
 * (SKOS, DCTERMS, PROV-O: read-only, original IRIs kept) once its official file is
 * uploaded or fetched. The backend owns the import rules; the helpers below mirror them for the live preview only.
 */
(function () {
    'use strict';

    const NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
    const MATCH_DELAY_MS = 300;
    // Source select values: a registry context name, or VOCAB_PREFIX + standard vocabulary id.
    const VOCAB_PREFIX = 'vocab:';

    function isValidName(name) {
        return NAME_RE.test(name || '');
    }

    function entityByName(catalog, name) {
        return (catalog.entities || []).find(e => e.name === name) || null;
    }

    function relatedEntities(catalog, name) {
        const out = [];
        (catalog.relationships || []).forEach(r => {
            if (r.domain === name && r.range !== name) {
                out.push({ name: r.range, relation: r.name, direction: 'out' });
            } else if (r.range === name && r.domain !== name) {
                out.push({ name: r.domain, relation: r.name, direction: 'in' });
            }
        });
        const self = entityByName(catalog, name);
        if (self && self.parent && entityByName(catalog, self.parent)) {
            out.push({ name: self.parent, relation: 'subClassOf', direction: 'parent' });
        }
        (catalog.entities || []).forEach(e => {
            if (e.parent === name) out.push({ name: e.name, relation: 'subClassOf', direction: 'child' });
        });
        return out;
    }

    function resolver(catalog, selectedNames, renames) {
        const selected = new Set(selectedNames);
        return function (name) {
            if (renames[name] && selected.has(name)) return { name: renames[name], imported: true };
            const entity = entityByName(catalog, name);
            if (entity && entity.exists) return { name, imported: false };
            if (selected.has(name)) return { name, imported: true };
            return { name: null, imported: false };
        };
    }

    function previewImport(catalog, selectedNames, renames, virtualNames) {
        const resolve = resolver(catalog, selectedNames, renames || {});
        const virtual = new Set(virtualNames || []);
        const entities = [...new Set(selectedNames)]
            .filter(n => !virtual.has(n) && resolve(n).imported).length;
        const relationships = (catalog.relationships || []).filter(r => {
            const d = resolve(r.domain);
            const g = resolve(r.range);
            return d.name && g.name && (d.imported || g.imported);
        }).length;
        return { entities, relationships };
    }

    function groupMatchesByContext(matches) {
        const byDomain = new Map();
        (matches || []).forEach(m => {
            if (!byDomain.has(m.domain)) {
                byDomain.set(m.domain, { domain: m.domain, versions: [] });
            }
            byDomain.get(m.domain).versions.push(m);
        });
        return [...byDomain.values()];
    }

    function parseSource(value) {
        const text = String(value || '');
        if (text.startsWith(VOCAB_PREFIX)) return { kind: 'vocabulary', id: text.slice(VOCAB_PREFIX.length) };
        return text ? { kind: 'context', name: text } : null;
    }

    // Vocabulary properties offered as relationships: object properties only (datatype,
    // annotation and untyped properties are never presented as relationships).
    function importableProperties(catalog) {
        return ((catalog && catalog.properties) || []).filter(p => p.importable && p.kind === 'object');
    }

    window.EntityImport = {
        isValidName, relatedEntities, previewImport, groupMatchesByContext, parseSource, importableProperties,
    };

    // ------------------------------------------------------------------
    // Modal wiring
    // ------------------------------------------------------------------

    const ARROWS = { out: '→', in: '←', parent: '↑', child: '↓' };
    const EMPTY_RELATED = '<p class="text-muted small mb-0">Select an entity to see its related entities.</p>';
    const state = {
        domain: '', version: '', catalog: null, selected: new Set(), renames: {}, mode: {},
        onSave: null, matches: [], lookupSeq: 0, checkedName: '', checking: false,
        term: null, reuse: null, parent: null,
        vocabulary: null, vocabularies: {}, props: new Set(),
    };
    const $ = id => document.getElementById(id);
    let lookupTimer = null;
    let termPicker = null;

    function counted(n, singular, plural) {
        return `${n} ${n === 1 ? singular : plural}`;
    }

    function clearSelection() {
        Object.assign(state, { catalog: null, selected: new Set(), renames: {}, mode: {}, props: new Set() });
    }

    function resetSelection(domain) {
        Object.assign(state, { domain, version: '', vocabulary: null });
        clearSelection();
    }

    // Versions arrive newest first: the latest one is always the preselected default.
    // Returns the selected version ('' when there is none).
    function setVersionOptions(versions) {
        const select = $('entityImportVersion');
        select.innerHTML = '';
        if (!versions.length) {
            select.add(new Option('Select a context first', ''));
            select.disabled = true;
            return '';
        }
        versions.forEach((v, i) => select.add(new Option(i === 0 ? `v${v} (latest)` : `v${v}`, v)));
        select.disabled = false;
        select.value = versions[0];
        return versions[0];
    }

    function showError(message) {
        const el = $('entityImportError');
        el.textContent = message || '';
        el.classList.toggle('d-none', !message);
    }

    async function getJson(url, options) {
        const resp = await fetch(url, Object.assign({ credentials: 'same-origin' }, options || {}));
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok || body.success === false) {
            const reason = [body.message, body.detail].filter(Boolean).join(': ');
            throw new Error(reason || `Request failed (${resp.status})`);
        }
        return body;
    }

    // ------------------------------------------------------------------
    // Tabs
    // ------------------------------------------------------------------

    function setAddTab(tab) {
        const create = tab === 'create';
        document.querySelectorAll('[data-add-tab]').forEach(b => b.classList.toggle('active', b.dataset.addTab === tab));
        $('addEntityPaneCreate').classList.toggle('d-none', !create);
        $('addEntityPaneReuse').classList.toggle('d-none', create);
        $('entityCreateConfirm').classList.toggle('d-none', !create);
        $('entityImportConfirm').classList.toggle('d-none', create);
        $('entityImportSummary').classList.toggle('d-none', create);
        showError('');
        if (create) {
            renderCreate();
        } else {
            loadDomains();
        }
    }

    // ------------------------------------------------------------------
    // Create from scratch
    // ------------------------------------------------------------------

    function localClassNames() {
        const classes = (typeof OntologyState !== 'undefined' && OntologyState.config && OntologyState.config.classes) || [];
        return new Set(classes.map(c => (c.name || '').toLowerCase()));
    }

    // The name typed in the create tab, trimmed, and whether it clashes with this context.
    function createName() {
        const name = $('entityCreateName').value.trim();
        const valid = isValidName(name);
        return { name, valid, local: valid && localClassNames().has(name.toLowerCase()) };
    }

    function renderCreate() {
        const { name, valid, local } = createName();
        const input = $('entityCreateName');
        input.classList.toggle('is-invalid', name !== '' && !valid);
        const localError = $('entityCreateLocal');
        localError.textContent = local
            ? `"${name}" already exists in this context. Edit that entity instead.`
            : '';
        localError.classList.toggle('d-none', !local);
        const checkingEl = $('entityCreateChecking');
        if (checkingEl) checkingEl.classList.toggle('d-none', !state.checking);
        const confirmBtn = $('entityCreateConfirm');
        confirmBtn.disabled = !valid || local || state.checking;
        const hasMatches = !local && state.checkedName === name && state.matches.length > 0;
        confirmBtn.textContent = hasMatches ? 'Create new here anyway' : 'Create entity';
        renderMatches();
    }

    function matchRow(group) {
        const m = group.versions[0];
        const domain = escapeHtml(group.domain);
        const version = escapeHtml(m.version);
        const entityName = escapeHtml(m.name);
        const versionControl = group.versions.length > 1
            ? `<select class="form-select form-select-sm d-inline-block w-auto py-0" data-match-version
                       aria-label="Version in ${domain}">
                   ${group.versions.map((v, i) => {
                       const vv = escapeHtml(v.version);
                       const vn = escapeHtml(v.name);
                       const label = i === 0 ? `v${vv} (latest)` : `v${vv}`;
                       return `<option value="${vv}" data-entity-name="${vn}" data-attributes="${v.attributes}">${label}</option>`;
                   }).join('')}
               </select>`
            : `v${version}`;
        return `
            <div class="d-flex align-items-center justify-content-between gap-2 py-1" data-match-row>
                <span class="small d-flex align-items-center flex-wrap gap-1">${escapeHtml(m.emoji || '📦')} <strong>${entityName}</strong>
                    <span>in <strong>${domain}</strong></span> ${versionControl}
                    <span>· <span data-match-attrs>${m.attributes}</span> attr.</span></span>
                <span class="btn-group btn-group-sm" role="group" aria-label="Reuse ${entityName} from ${domain}">
                    <button type="button" class="btn btn-outline-secondary" data-match-action="copy"
                            data-domain="${domain}" data-version="${version}" data-entity-name="${entityName}">Copy</button>
                    <button type="button" class="btn btn-outline-secondary" data-match-action="link"
                            data-domain="${domain}" data-version="${version}" data-entity-name="${entityName}">Link</button>
                </span>
            </div>`;
    }

    function renderMatches() {
        const box = $('entityCreateMatches');
        const { name, local } = createName();
        const matches = local ? [] : state.matches;
        const groups = groupMatchesByContext(matches);
        box.classList.toggle('d-none', !groups.length);
        if (!groups.length) {
            box.innerHTML = '';
            return;
        }
        box.innerHTML = `
            <div class="fw-semibold small mb-1">
                <i class="bi bi-exclamation-triangle me-1"></i>"${escapeHtml(name)}" already exists in another context.
            </div>
            ${groups.map(matchRow).join('')}
            <div class="text-muted small mt-2">Copy or link it instead, or click <strong>Create new here anyway</strong> to create a separate local entity.</div>`;
    }

    function scheduleLookup() {
        clearTimeout(lookupTimer);
        state.lookupSeq += 1;
        state.matches = [];
        state.checkedName = '';
        state.checking = false;
        renderCreate();
        const { valid, local } = createName();
        if (!valid || local) return;
        const seq = state.lookupSeq;
        lookupTimer = setTimeout(() => lookupMatches(seq), MATCH_DELAY_MS);
    }

    async function lookupMatches(seq) {
        const name = createName().name;
        state.checking = true;
        renderCreate();
        try {
            const body = await getJson(`/ontology/entity-import/matches?name=${encodeURIComponent(name)}`);
            if (seq !== state.lookupSeq) return;
            state.matches = body.matches || [];
            state.checkedName = name;
        } catch (err) {
            if (seq !== state.lookupSeq) return;
            state.matches = [];
            state.checkedName = name;
            showError(err.message);
        } finally {
            if (seq === state.lookupSeq) {
                state.checking = false;
                renderCreate();
            }
        }
    }

    // ------------------------------------------------------------------
    // Existing term (OntologyTermPicker)
    // ------------------------------------------------------------------

    function termActions(verdict) {
        const buttons = verdict === 'existing'
            ? `<button type="button" class="btn btn-sm btn-outline-secondary" data-term-action="open">Open entity</button>
               <button type="button" class="btn btn-sm btn-outline-secondary" data-term-action="parent">Use as parent class</button>`
            : '';
        return `<div class="mt-2 d-flex gap-2 flex-wrap">${buttons}
            <button type="button" class="btn btn-sm btn-link" data-term-action="clear">Clear</button></div>`;
    }

    function renderTermSelection() {
        const box = $('entityTermSelected');
        const entry = state.term;
        box.classList.remove('alert-info', 'alert-warning');
        box.classList.toggle('d-none', !entry);
        if (!entry) {
            box.innerHTML = '';
            return;
        }
        const verdict = OntologyTermPicker.classReuse(entry, OntologyState.config);
        const label = `<strong>${escapeHtml(entry.label)}</strong>`;
        const localName = `<strong>${escapeHtml(entry.localName)}</strong>`;
        const iri = `<code class="d-block small text-break mt-1">${escapeHtml(entry.iri)}</code>`;
        const messages = {
            existing: `${label} is already an entity in this ontology. Open it, or use it as the parent class of the new entity.`,
            create: `${label} is referenced by ${escapeHtml(entry.referencedBy.join(', '))} but is not an entity yet. `
                + `It will be created with its original IRI. Keep the name ${localName} to keep this IRI.`,
            'name-taken': `A local entity is already named ${localName}, so ${label} cannot be created with its original IRI.`,
        };
        box.classList.add(verdict === 'name-taken' ? 'alert-warning' : 'alert-info');
        box.innerHTML = `<div class="small">${messages[verdict]}</div>${iri}${termActions(verdict)}`;
    }

    function renderParent() {
        const box = $('entityCreateParent');
        const parent = state.parent;
        box.classList.toggle('d-none', !parent);
        box.innerHTML = parent
            ? `Parent class: <strong>${escapeHtml(parent.name)}</strong>
               <code class="text-break">${escapeHtml(parent.iri)}</code>
               <button type="button" class="btn btn-link btn-sm p-0 ms-1 align-baseline" data-clear-parent>Remove</button>`
            : '';
    }

    function onTermSelected(entry) {
        state.term = entry;
        state.reuse = OntologyTermPicker.classReuse(entry, OntologyState.config) === 'create' ? entry : null;
        if (state.reuse) {
            $('entityCreateName').value = entry.localName;
            scheduleLookup();
        }
        renderTermSelection();
    }

    function clearTerm() {
        state.term = null;
        state.reuse = null;
        if (termPicker) termPicker.clear();
        renderTermSelection();
    }

    // The generator keeps a stored IRI only while the name equals its local name
    // (OntologyGenerator._effective_uri): renaming drops the reuse.
    function dropReuseIfRenamed() {
        if (state.reuse && $('entityCreateName').value.trim() !== state.reuse.localName) clearTerm();
    }

    function onTermAction(action) {
        const entry = state.term;
        if (!entry) return;
        if (action === 'clear') {
            clearTerm();
        } else if (action === 'parent') {
            state.parent = entry;
            clearTerm();
            renderParent();
            $('entityCreateName').focus();
        } else if (action === 'open') {
            const idx = OntologyState.config.classes.indexOf(entry.item);
            if (idx < 0) return;
            closeModal();
            if (typeof openEntityPanelForEdit === 'function') {
                openEntityPanelForEdit(idx, { onSave: state.onSave || (() => initOntologyMap()) });
            }
        }
    }

    function closeModal() {
        bootstrap.Modal.getOrCreateInstance($('entityImportModal')).hide();
    }

    // Creates the entity in the current ontology, persists it, refreshes Studio,
    // and opens the entity detail panel so the user can add attributes right away.
    // If the cross-context check has not completed yet, awaits it first and stays
    // in the modal when matches are found so the user can choose Copy / Link / Create anyway.
    async function createFromScratch() {
        const { name, valid, local } = createName();
        if (!valid || local || state.checking) return;
        if (state.checkedName !== name) {
            clearTimeout(lookupTimer);
            state.lookupSeq += 1;
            await lookupMatches(state.lookupSeq);
            if (state.matches.length > 0) return;
        }
        const confirmBtn = $('entityCreateConfirm');
        confirmBtn.disabled = true;
        showError('');
        try {
            const classData = {
                name,
                localName: name,
                label: name,
                comment: '',
                description: '',
                emoji: '📦',
                dataProperties: [],
            };
            const reused = state.reuse && state.reuse.localName === name ? state.reuse : null;
            if (reused) classData.uri = reused.iri;
            if (state.parent) classData.parent = state.parent.name;
            OntologyState.config.classes.push(classData);
            const newIdx = OntologyState.config.classes.length - 1;
            await window.saveConfigToSession();
            if (typeof autoGenerateOwl === 'function') await autoGenerateOwl();
            if (typeof updateClassesList === 'function') updateClassesList();
            if (typeof state.onSave === 'function') {
                state.onSave({ entityName: name, requiresMapRebuild: true });
            } else if (typeof initOntologyMap === 'function') {
                initOntologyMap();
            }
            closeModal();
            showNotification(reused ? `Entity "${name}" created with IRI ${reused.iri}` : `Entity "${name}" created`, 'success', 2000);
            if (typeof openEntityPanelForEdit === 'function') {
                openEntityPanelForEdit(newIdx, { onSave: state.onSave || (() => initOntologyMap()) });
            }
        } catch (err) {
            showError(err.message || 'Failed to create entity');
            renderCreate();
        }
    }

    async function importMatch(action, domain, version, entityName) {
        const name = entityName || createName().name;
        const box = $('entityCreateMatches');
        box.querySelectorAll('button, select').forEach(el => { el.disabled = true; });
        showError('');
        try {
            const result = await postImport({
                domain,
                version,
                entities: action === 'copy' ? [name] : [],
                links: action === 'link' ? [name] : [],
                renames: {},
            });
            closeModal();
            notifyImport(result);
        } catch (err) {
            showError(err.message);
            renderMatches();
        }
    }

    // ------------------------------------------------------------------
    // Reuse existing
    // ------------------------------------------------------------------

    function optgroup(label, options) {
        const group = document.createElement('optgroup');
        group.label = label;
        options.forEach(o => group.appendChild(o));
        return group;
    }

    // Standard vocabularies never need the registry: they are listed even when it is unavailable.
    async function loadDomains() {
        const select = $('entityImportDomain');
        if (select.options.length > 1) return;
        const [vocabularies, registry] = await Promise.all([
            getJson('/ontology/entity-import/sources').then(b => ({ sources: b.sources || [] }), err => ({ error: err })),
            getJson('/ontology/bridges/domains').then(b => ({ domains: b.domains || [] }), err => ({ error: err })),
        ]);
        const sources = vocabularies.sources || [];
        state.vocabularies = Object.fromEntries(sources.map(v => [v.id, v]));
        if (sources.length) {
            select.appendChild(optgroup('Standard vocabularies', sources.map(v => {
                const option = new Option(`${v.label} · ${v.title}`, `${VOCAB_PREFIX}${v.id}`);
                option.title = v.description || '';
                return option;
            })));
        }
        const domains = registry.domains || [];
        if (domains.length) {
            select.appendChild(optgroup('Registry contexts', domains.map(d => new Option(d.name, d.name))));
        }
        const problems = [];
        if (vocabularies.error) problems.push(`Standard vocabularies are unavailable: ${vocabularies.error.message}`);
        if (registry.error) problems.push(registry.error.message);
        else if (!domains.length && !sources.length) problems.push('No other context in the registry.');
        showError(problems.join(' '));
    }

    // A standard vocabulary: one version (the loaded file), read-only, copy only.
    async function loadVocabulary(id) {
        const value = `${VOCAB_PREFIX}${id}`;
        resetSelection(value);
        const source = state.vocabularies[id] || { id, label: id, version: '' };
        Object.assign(state, { vocabulary: source, version: source.version });
        showError('');
        $('entityImportSearch').value = '';
        const versionSelect = $('entityImportVersion');
        versionSelect.innerHTML = '';
        versionSelect.add(new Option(source.available ? source.version : 'Not loaded', source.version));
        versionSelect.disabled = true;
        if (!source.available) {
            $('entityImportBody').classList.add('d-none');
            render();
            return;
        }
        $('entityImportList').innerHTML =
            '<div class="text-muted small"><span class="spinner-border spinner-border-sm me-2"></span>Loading…</div>';
        $('entityImportRelated').innerHTML = EMPTY_RELATED;
        $('entityImportBody').classList.remove('d-none');
        render();
        try {
            const catalog = await getJson(`/ontology/entity-import/vocabularies/${encodeURIComponent(id)}/catalog`);
            if (state.domain !== value) return;
            state.catalog = catalog;
        } catch (err) {
            if (state.domain !== value) return;
            $('entityImportBody').classList.add('d-none');
            showError(err.message);
        }
        render();
    }

    // Upload or fetch the official file of the selected vocabulary, then show its terms.
    async function loadVocabularyFile(action, options) {
        const id = state.vocabulary.id;
        const controls = [$('entityImportVocabFile'), $('entityImportVocabFetch')];
        controls.forEach(c => { c.disabled = true; });
        showError('');
        try {
            const body = await getJson(
                `/ontology/entity-import/vocabularies/${encodeURIComponent(id)}/${action}`,
                Object.assign({ method: 'POST' }, options),
            );
            state.vocabularies[id] = body.source;
            if (state.vocabulary && state.vocabulary.id === id) await loadVocabulary(id);
        } catch (err) {
            showError(err.message);
        } finally {
            controls.forEach(c => { c.disabled = false; });
        }
    }

    function uploadVocabularyFile(e) {
        const file = e.target.files[0];
        if (!file) return;
        const form = new FormData();
        form.append('file', file);
        e.target.value = '';
        loadVocabularyFile('upload', { body: form });
    }

    // Step 1: the context's versions. The latest is preselected; the user may pick another.
    async function loadVersions(domain) {
        const source = parseSource(domain);
        if (source && source.kind === 'vocabulary') {
            loadVocabulary(source.id);
            return;
        }
        resetSelection(domain);
        showError('');
        $('entityImportBody').classList.add('d-none');
        $('entityImportSearch').value = '';
        setVersionOptions([]);
        render();
        if (!domain) return;
        try {
            const body = await getJson(`/ontology/entity-import/domains/${encodeURIComponent(domain)}/versions`);
            if (state.domain !== domain) return;
            if (!body.versions.length) {
                showError(`Context "${domain}" has no version to import from.`);
                return;
            }
            loadCatalog(setVersionOptions(body.versions));
        } catch (err) {
            if (state.domain !== domain) return;
            showError(err.message);
        }
    }

    // Step 2: the entities of the chosen version. That version is kept on each imported entity.
    async function loadCatalog(version) {
        const domain = state.domain;
        clearSelection();
        state.version = version;
        showError('');
        $('entityImportSearch').value = '';
        $('entityImportBody').classList.add('d-none');
        render();
        if (!version) return;
        $('entityImportList').innerHTML =
            '<div class="text-muted small"><span class="spinner-border spinner-border-sm me-2"></span>Loading…</div>';
        $('entityImportRelated').innerHTML = EMPTY_RELATED;
        $('entityImportBody').classList.remove('d-none');
        const url = `/ontology/entity-import/domains/${encodeURIComponent(domain)}/catalog`
            + `?version=${encodeURIComponent(version)}`;
        try {
            const catalog = await getJson(url);
            if (state.domain !== domain || state.version !== version) return;
            state.catalog = catalog;
        } catch (err) {
            if (state.domain !== domain || state.version !== version) return;
            $('entityImportBody').classList.add('d-none');
            showError(err.message);
        }
        render();
    }

    function toggle(name, checked) {
        if (checked) {
            state.selected.add(name);
        } else {
            state.selected.delete(name);
            delete state.renames[name];
            delete state.mode[name];
        }
        render();
    }

    // Modes: 'copy' (Copy, or Keep existing when the name exists), 'virtual', 'rename'.
    function modeOf(name) {
        return state.mode[name] || 'copy';
    }

    function virtualNames() {
        if (!state.catalog) return [];
        return [...state.selected].filter(n => modeOf(n) === 'virtual');
    }

    function modeButton(name, mode, label, current) {
        const active = mode === current ? 'active' : '';
        return `<button type="button" class="btn btn-outline-secondary ${active}" data-mode="${mode}" data-name="${escapeHtml(name)}">${label}</button>`;
    }

    function virtualNote(e) {
        const source = escapeHtml(`${state.domain} v${state.version}`);
        const what = e.exists
            ? `The local <strong>${escapeHtml(e.name)}</strong> becomes a reference.`
            : 'Nothing is copied: the entity stays in its source context.';
        const warning = e.exists && e.existing_mapped
            ? '<div class="text-warning small mt-1"><i class="bi bi-exclamation-triangle me-1"></i>The local mapping of this entity becomes inactive. Unlink restores it.</div>'
            : '';
        return `<div class="text-muted small mt-1">Link with <strong>${source}</strong>. ${what}</div>${warning}`;
    }

    // Standard vocabulary terms are only copied (no source context to link to, and a new
    // name would invent an IRI the vocabulary does not define).
    function vocabularyChoice(e) {
        const note = e.exists
            ? `An entity named <strong>${escapeHtml(e.name)}</strong> already exists here: it is kept.`
            : `Copied with its original IRI <code class="text-break">${escapeHtml(e.uri || '')}</code>.`;
        return `<div class="text-muted small mt-1">${note}</div>`;
    }

    function vocabularyMeta(e) {
        const curie = e.curie ? `<code>${escapeHtml(e.curie)}</code>` : '';
        const text = e.description ? ` ${escapeHtml(e.description)}` : '';
        return `<div class="small text-muted ms-4">${curie}${text}</div>`;
    }

    function choiceControls(e) {
        if (state.vocabulary) return vocabularyChoice(e);
        const name = escapeHtml(e.name);
        const mode = modeOf(e.name);
        const copyLabel = e.exists ? 'Keep existing' : 'Copy';
        const buttons = [modeButton(e.name, 'copy', copyLabel, mode), modeButton(e.name, 'virtual', 'Link', mode)];
        if (e.exists) buttons.push(modeButton(e.name, 'rename', 'Rename', mode));
        const value = state.renames[e.name] || '';
        const input = mode === 'rename'
            ? `<input type="text" class="form-control form-control-sm mt-2 ${isValidName(value) ? '' : 'is-invalid'}"
                      data-rename="${name}" value="${escapeHtml(value)}" aria-label="New name for ${name}">`
            : '';
        const note = mode === 'virtual' ? virtualNote(e) : '';
        return `
            <div class="btn-group btn-group-sm mt-2" role="group" aria-label="Import mode for ${name}">
                ${buttons.join('')}
            </div>${input}${note}`;
    }

    function entityRow(e) {
        const name = escapeHtml(e.name);
        const checked = state.selected.has(e.name);
        const exists = e.exists ? '<span class="badge text-bg-warning ms-2">Exists</span>' : '';
        return `
            <div class="list-group-item">
                <div class="form-check mb-0">
                    <input class="form-check-input" type="checkbox" id="ei-${name}" data-entity="${name}" ${checked ? 'checked' : ''}>
                    <label class="form-check-label" for="ei-${name}">
                        ${escapeHtml(e.emoji || '📦')} ${escapeHtml(e.label || e.name)}
                        <span class="text-muted small">· ${e.attributes} attr.</span>${exists}
                    </label>
                    ${state.vocabulary ? vocabularyMeta(e) : ''}
                </div>${checked ? choiceControls(e) : ''}
            </div>`;
    }

    function relatedBlock(name) {
        const rows = relatedEntities(state.catalog, name).map(r => {
            const id = escapeHtml(`eir-${name}-${r.direction}-${r.relation}-${r.name}`);
            return `
                <div class="form-check">
                    <input class="form-check-input" type="checkbox" id="${id}" data-entity="${escapeHtml(r.name)}"
                           ${state.selected.has(r.name) ? 'checked' : ''}>
                    <label class="form-check-label small" for="${id}">
                        ${ARROWS[r.direction]} ${escapeHtml(r.relation)} <strong>${escapeHtml(r.name)}</strong>
                    </label>
                </div>`;
        }).join('');
        return `
            <div class="mb-3">
                <div class="fw-semibold small mb-1">${escapeHtml(name)}</div>
                ${rows || '<p class="text-muted small mb-0">No related entities.</p>'}
            </div>`;
    }

    function effectiveRenames() {
        const out = {};
        Object.keys(state.mode).forEach(n => {
            if (state.mode[n] === 'rename') out[n] = (state.renames[n] || '').trim();
        });
        return out;
    }

    function propertyHint(p) {
        if (p.range) return `→ ${escapeHtml(p.range)}`;
        const hints = (p.range_includes || []).map(uri => uri.split(/[#/]/).pop());
        return hints.length ? `range suggestion: ${escapeHtml(hints.join(', '))}` : 'no source or target';
    }

    function propertyRow(p) {
        const id = escapeHtml(`eip-${p.name}`);
        const blocked = p.exists || p.name_taken;
        const badge = p.exists
            ? '<span class="badge text-bg-warning ms-2">Exists</span>'
            : (p.name_taken ? '<span class="badge text-bg-warning ms-2">Name in use</span>' : '');
        return `
            <div class="list-group-item">
                <div class="form-check mb-0">
                    <input class="form-check-input" type="checkbox" id="${id}" data-vocab-prop="${escapeHtml(p.name)}"
                           ${state.props.has(p.name) ? 'checked' : ''} ${blocked ? 'disabled' : ''}>
                    <label class="form-check-label" for="${id}">
                        ${escapeHtml(p.label || p.name)} <code class="small">${escapeHtml(p.curie || '')}</code>
                        <span class="text-muted small">${propertyHint(p)}</span>${badge}
                    </label>
                    <div class="small text-muted ms-4">${escapeHtml(p.comment || '')}</div>
                </div>
            </div>`;
    }

    function vocabularyStatus(v) {
        if (!v.available) return 'Not loaded';
        return v.verified ? 'Official file' : 'Loaded, differs from the official file';
    }

    function renderVocabulary() {
        const notice = $('entityImportVocabNotice');
        const block = $('entityImportPropsBlock');
        $('entityImportVocabLoad').classList.toggle('d-none', !state.vocabulary);
        const v = state.vocabulary;
        notice.classList.toggle('d-none', !v);
        block.classList.toggle('d-none', !(v && state.catalog));
        if (!v) {
            notice.innerHTML = '';
            return;
        }
        notice.innerHTML = `<strong>${escapeHtml(v.label)}</strong> ${escapeHtml(v.title || '')}
            <span class="badge text-bg-secondary ms-1">${vocabularyStatus(v)}</span>
            <div class="small mt-1">Official file:
            <a href="${escapeHtml(v.source_url || '')}" target="_blank" rel="noopener">${escapeHtml(v.source_url || '')}</a>
            · <a href="${escapeHtml(v.license_url || '')}" target="_blank" rel="noopener">${escapeHtml(v.license || '')}</a>.
            Read-only: selected terms are copied into this context with their original IRIs, labels and
            comments; the vocabulary itself is never modified.</div>`;
        if (!state.catalog) return;
        const filter = ($('entityImportSearch').value || '').toLowerCase();
        const offered = importableProperties(state.catalog);
        const rows = offered
            .filter(p => !filter || `${p.label} ${p.name} ${p.curie}`.toLowerCase().includes(filter))
            .map(propertyRow).join('');
        $('entityImportProps').innerHTML = rows || '<p class="text-muted small mb-0">No relationships.</p>';
        const others = (state.catalog.properties || []).length - offered.length;
        $('entityImportPropsNote').textContent = others > 0
            ? `${counted(others, 'datatype or untyped property is', 'datatype or untyped properties are')} not offered as relationships.`
            : '';
    }

    function renderSummary() {
        const confirm = $('entityImportConfirm');
        const summary = $('entityImportSummary');
        if (!state.catalog) {
            confirm.disabled = true;
            summary.textContent = '';
            return;
        }
        if (state.vocabulary) {
            const copied = previewImport(state.catalog, [...state.selected], {}, []);
            const rels = copied.relationships + state.props.size;
            summary.textContent = `${counted(copied.entities, 'entity', 'entities')} and `
                + `${counted(rels, 'relationship', 'relationships')} will be copied`;
            confirm.disabled = copied.entities === 0 && state.props.size === 0;
            return;
        }
        const renames = effectiveRenames();
        const virtual = virtualNames();
        const preview = previewImport(state.catalog, [...state.selected], renames, virtual);
        summary.textContent = `${counted(preview.entities, 'entity', 'entities')}, `
            + `${counted(virtual.length, 'virtual entity', 'virtual entities')} and `
            + `${counted(preview.relationships, 'relationship', 'relationships')} will be added`;
        const nothing = preview.entities === 0 && virtual.length === 0;
        confirm.disabled = nothing || !Object.values(renames).every(isValidName);
    }

    function render() {
        if (state.catalog) {
            const filter = ($('entityImportSearch').value || '').toLowerCase();
            const rows = state.catalog.entities
                .filter(e => !filter || (e.label || e.name).toLowerCase().includes(filter))
                .map(entityRow).join('');
            $('entityImportList').innerHTML = rows || '<p class="text-muted small mb-0">No entities.</p>';
            const selected = [...state.selected];
            $('entityImportRelated').innerHTML = selected.length
                ? selected.map(relatedBlock).join('')
                : EMPTY_RELATED;
        }
        renderVocabulary();
        renderSummary();
    }

    // ------------------------------------------------------------------
    // Import (shared by the reuse tab and the create tab's match actions)
    // ------------------------------------------------------------------

    async function postImport(payload) {
        const result = await getJson('/ontology/entity-import', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
        });
        await loadOntologyFromSession();
        initOntologyMap();
        return result;
    }

    function notifyImport(result) {
        showNotification(
            `Imported ${counted(result.imported.length, 'entity', 'entities')}, `
                + `${counted(result.linked.length, 'virtual entity', 'virtual entities')} and `
                + `${counted(result.relationships.length, 'relationship', 'relationships')}`,
            'success'
        );
        const renamed = Object.keys(result.uri_renames || {}).length;
        if (renamed) {
            showNotification(
                `${counted(renamed, 'class', 'classes')} now use the IRI of the source context. `
                    + 'Rebuild the graph to refresh instance IRIs.',
                'info'
            );
        }
        const skipped = result.skipped.map(s => s.name)
            .concat(result.skipped_relationships.map(s => s.name));
        if (skipped.length) {
            showNotification(`Kept existing / skipped: ${skipped.join(', ')}`, 'warning');
        }
    }

    async function runVocabularyImport() {
        try {
            const result = await postImport({
                vocabulary: state.vocabulary.id,
                entities: [...state.selected],
                properties: [...state.props],
            });
            closeModal();
            notifyImport(result);
        } catch (err) {
            showError(err.message);
            renderSummary();
        }
    }

    async function runImport() {
        $('entityImportConfirm').disabled = true;
        showError('');
        if (state.vocabulary) {
            await runVocabularyImport();
            return;
        }
        const virtual = virtualNames();
        try {
            const result = await postImport({
                domain: state.domain,
                version: state.version,
                entities: [...state.selected].filter(n => !virtual.includes(n)),
                links: virtual,
                renames: effectiveRenames(),
            });
            closeModal();
            notifyImport(result);
        } catch (err) {
            showError(err.message);
            renderSummary();
        }
    }

    // ------------------------------------------------------------------
    // Opening and wiring
    // ------------------------------------------------------------------

    function openModal(options) {
        state.onSave = (options && options.onSave) || null;
        resetSelection('');
        clearTimeout(lookupTimer);
        state.lookupSeq += 1;
        state.matches = [];
        state.checkedName = '';
        state.checking = false;
        Object.assign(state, { term: null, reuse: null, parent: null });
        if (termPicker) termPicker.clear();
        renderTermSelection();
        renderParent();
        $('entityCreateName').value = '';
        $('entityImportSearch').value = '';
        $('entityImportBody').classList.add('d-none');
        $('entityImportDomain').innerHTML = '<option value="">Select a context or vocabulary…</option>';
        setVersionOptions([]);
        render();
        setAddTab('create');
        bootstrap.Modal.getOrCreateInstance($('entityImportModal')).show();
    }

    // Used by the canvas right-click "Add Entity" menu item.
    window.openAddEntityModal = openModal;

    document.addEventListener('DOMContentLoaded', function () {
        const modal = $('entityImportModal');
        if (!modal) return;
        modal.addEventListener('shown.bs.modal', () => $('entityCreateName').focus());
        document.querySelectorAll('[data-add-tab]').forEach(b => {
            b.addEventListener('click', () => setAddTab(b.dataset.addTab));
        });

        $('entityCreateName').addEventListener('input', () => {
            dropReuseIfRenamed();
            scheduleLookup();
        });
        if (window.OntologyTermPicker) {
            termPicker = OntologyTermPicker.attach($('entityTermSearch'), { kinds: ['class'], onSelect: onTermSelected });
        }
        $('entityTermSelected').addEventListener('click', e => {
            const btn = e.target.closest('[data-term-action]');
            if (btn) onTermAction(btn.dataset.termAction);
        });
        $('entityCreateParent').addEventListener('click', e => {
            if (!e.target.closest('[data-clear-parent]')) return;
            state.parent = null;
            renderParent();
        });
        $('entityCreateName').addEventListener('keydown', e => {
            if (e.key === 'Enter') {
                e.preventDefault();
                createFromScratch();
            }
        });
        $('entityCreateConfirm').addEventListener('click', createFromScratch);
        $('entityCreateMatches').addEventListener('click', e => {
            const btn = e.target.closest('[data-match-action]');
            if (btn) importMatch(btn.dataset.matchAction, btn.dataset.domain, btn.dataset.version, btn.dataset.entityName);
        });
        $('entityCreateMatches').addEventListener('change', e => {
            const select = e.target.closest('[data-match-version]');
            if (!select) return;
            const row = select.closest('[data-match-row]');
            if (!row) return;
            const opt = select.options[select.selectedIndex];
            const version = select.value;
            const entityName = (opt && opt.dataset.entityName) || '';
            const attrsEl = row.querySelector('[data-match-attrs]');
            if (attrsEl && opt && opt.dataset.attributes !== undefined) {
                attrsEl.textContent = opt.dataset.attributes;
            }
            row.querySelectorAll('[data-match-action]').forEach(btn => {
                btn.dataset.version = version;
                if (entityName) btn.dataset.entityName = entityName;
            });
        });

        $('entityImportDomain').addEventListener('change', e => loadVersions(e.target.value));
        $('entityImportVersion').addEventListener('change', e => loadCatalog(e.target.value));
        $('entityImportSearch').addEventListener('input', render);
        $('entityImportConfirm').addEventListener('click', runImport);
        $('entityImportVocabFile').addEventListener('change', uploadVocabularyFile);
        $('entityImportVocabFetch').addEventListener('click', () => loadVocabularyFile('fetch'));
        modal.addEventListener('change', e => {
            const name = e.target.dataset && e.target.dataset.entity;
            if (name) toggle(name, e.target.checked);
            const prop = e.target.dataset && e.target.dataset.vocabProp;
            if (prop) {
                if (e.target.checked) state.props.add(prop); else state.props.delete(prop);
                render();
            }
        });
        modal.addEventListener('click', e => {
            const btn = e.target.closest('[data-mode]');
            if (!btn) return;
            const name = btn.dataset.name;
            state.mode[name] = btn.dataset.mode;
            if (btn.dataset.mode === 'rename' && !state.renames[name]) {
                state.renames[name] = `${name}_${state.domain.replace(/[^A-Za-z0-9_]/g, '_')}`;
            }
            render();
        });
        // Typing a new name only refreshes the summary so the field keeps focus.
        $('entityImportList').addEventListener('input', e => {
            const name = e.target.dataset && e.target.dataset.rename;
            if (!name) return;
            state.renames[name] = e.target.value;
            e.target.classList.toggle('is-invalid', !isValidName(e.target.value.trim()));
            renderSummary();
        });
    });
})();
