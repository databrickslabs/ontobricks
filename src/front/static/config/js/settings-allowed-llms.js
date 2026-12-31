/**
 * Settings → Global → Allowed LLMs: "Available" and "Allowed" transfer lists.
 *
 * settings.js calls AllowedLlms.load() on page load and AllowedLlms.save()
 * from the shared Save button.
 */
(function () {
    'use strict';

    const GROUPS = [
        { kind: 'ai_gateway', label: 'AI Gateway' },
        { kind: 'serving', label: 'Model Serving' }
    ];

    let hydrated = false;
    let discovered = null; // null until the workspace endpoints are listed
    let allowed = new Map();

    const el = (id) => document.getElementById(id);
    const keyOf = (endpoint) => `${endpoint.kind}:${endpoint.name}`;
    const toEntry = (endpoint) => ({
        name: endpoint.name,
        kind: endpoint.kind || 'serving',
        comment: endpoint.comment || ''
    });

    function fillList(select, endpoints, labelOf) {
        select.replaceChildren();
        GROUPS.forEach((group) => {
            const members = endpoints
                .filter((endpoint) => endpoint.kind === group.kind)
                .sort((a, b) => a.name.localeCompare(b.name));
            if (members.length === 0) return;
            const optgroup = document.createElement('optgroup');
            optgroup.label = group.label;
            members.forEach((endpoint) => {
                const option = document.createElement('option');
                option.value = keyOf(endpoint);
                option.textContent = labelOf(endpoint);
                option.title = endpoint.comment || endpoint.name;
                optgroup.appendChild(option);
            });
            select.appendChild(optgroup);
        });
    }

    function render() {
        const query = el('allowedLlmsSearch').value.trim().toLowerCase();
        const found = new Set((discovered || []).map(keyOf));
        const available = (discovered || []).filter((e) => !allowed.has(keyOf(e)));
        const visible = available.filter((e) =>
            `${e.name} ${e.comment}`.toLowerCase().includes(query)
        );
        fillList(el('allowedLlmsAvailable'), visible, (e) => e.name);
        fillList(el('allowedLlmsSelected'), Array.from(allowed.values()), (e) =>
            discovered && !found.has(keyOf(e)) ? `${e.name} (not found in workspace)` : e.name
        );
        el('allowedLlmsAvailableCount').textContent = query
            ? `${visible.length} of ${available.length}`
            : String(available.length);
        el('allowedLlmsSelectedCount').textContent = String(allowed.size);
        updateButtons();
    }

    function updateButtons() {
        el('allowedLlmsAdd').disabled = el('allowedLlmsAvailable').selectedOptions.length === 0;
        el('allowedLlmsRemove').disabled = el('allowedLlmsSelected').selectedOptions.length === 0;
    }

    function selectedKeys(id) {
        return Array.from(el(id).selectedOptions, (option) => option.value);
    }

    function add() {
        const byKey = new Map((discovered || []).map((e) => [keyOf(e), e]));
        selectedKeys('allowedLlmsAvailable').forEach((key) => allowed.set(key, byKey.get(key)));
        render();
    }

    function remove() {
        selectedKeys('allowedLlmsSelected').forEach((key) => allowed.delete(key));
        render();
    }

    async function discover() {
        const status = el('allowedLlmsStatus');
        const refresh = el('allowedLlmsRefresh');
        status.textContent = 'Loading workspace LLM endpoints…';
        refresh.disabled = true;
        try {
            const resp = await fetch('/mapping/wizard/llm-endpoints?include_all=true', {
                credentials: 'same-origin'
            });
            if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
            const data = await resp.json();
            discovered = (data.endpoints || []).map(toEntry);
            status.textContent = '';
        } catch (error) {
            console.error('Listing LLM endpoints failed:', error);
            status.textContent = 'Could not load the workspace LLM endpoints. Use Refresh to try again.';
        } finally {
            refresh.disabled = false;
            render();
        }
    }

    async function showPanel() {
        const restricted = el('allowedLlmsRestrict').checked;
        el('allowedLlmsPickerPanel').classList.toggle('d-none', !restricted);
        if (!restricted) return;
        render();
        if (discovered === null) await discover();
    }

    function bind() {
        const toggle = el('allowedLlmsRestrict');
        if (toggle.dataset.bound) return;
        toggle.dataset.bound = '1';
        toggle.addEventListener('change', showPanel);
        el('allowedLlmsSearch').addEventListener('input', render);
        el('allowedLlmsRefresh').addEventListener('click', discover);
        el('allowedLlmsAdd').addEventListener('click', add);
        el('allowedLlmsRemove').addEventListener('click', remove);
        el('allowedLlmsAvailable').addEventListener('change', updateButtons);
        el('allowedLlmsSelected').addEventListener('change', updateButtons);
        el('allowedLlmsAvailable').addEventListener('dblclick', add);
        el('allowedLlmsSelected').addEventListener('dblclick', remove);
    }

    async function load() {
        const toggle = el('allowedLlmsRestrict');
        if (!toggle) return;
        bind();
        hydrated = false;
        toggle.disabled = true;
        try {
            const resp = await fetch('/settings/allowed-llm-endpoints', { credentials: 'same-origin' });
            const result = await resp.json();
            if (!result.success) throw new Error(result.message || `HTTP ${resp.status}`);
            const entries = (result.allowed_llm_endpoints || []).map(toEntry);
            allowed = new Map(entries.map((e) => [keyOf(e), e]));
            toggle.checked = allowed.size > 0;
            toggle.disabled = false;
            hydrated = true;
            el('allowedLlmsNote').textContent = '';
        } catch (error) {
            console.error('Reading the Allowed LLMs setting failed:', error);
            el('allowedLlmsNote').textContent =
                'Could not read the current setting, so it cannot be changed from this page. Reload to try again.';
            return;
        }
        await showPanel();
    }

    /** Persist the list; returns an error message, or '' on success / nothing to save. */
    async function save() {
        // An unhydrated form must never overwrite the stored list.
        if (!hydrated) return '';
        const restricted = el('allowedLlmsRestrict').checked;
        if (restricted && allowed.size === 0) {
            return 'add at least one LLM to the Allowed list, or untick the restriction';
        }
        const endpoints = restricted
            ? Array.from(allowed.values(), ({ name, kind }) => ({ name, kind }))
            : [];
        try {
            const resp = await fetch('/settings/save-allowed-llm-endpoints', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ allowed_llm_endpoints: endpoints })
            });
            const result = await resp.json();
            return result.success ? '' : (result.message || result.detail || 'save failed');
        } catch (error) {
            return error.message;
        }
    }

    window.AllowedLlms = { load, save };
})();
