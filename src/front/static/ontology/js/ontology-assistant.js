/**
 * OntoBricks – ontology-assistant.js
 * AI chat inside a floating popup (bottom-left of the canvas) for modifying
 * the ontology via natural language.
 */

(function () {
    'use strict';

    const MAX_HISTORY = 20;

    let conversationHistory = [];
    let isSending = false;
    let initialized = false;

    const OB_ICON_SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32" fill="none" width="16" height="16">'
        + '<g stroke="#fff" stroke-width="1.5"><line x1="16" y1="5" x2="24" y2="9"/><line x1="24" y1="9" x2="26" y2="16"/>'
        + '<line x1="26" y1="16" x2="24" y2="23"/><line x1="24" y1="23" x2="16" y2="27"/>'
        + '<line x1="16" y1="27" x2="8" y2="23"/><line x1="8" y1="23" x2="6" y2="16"/>'
        + '<line x1="6" y1="16" x2="8" y2="9"/><line x1="8" y1="9" x2="16" y2="5"/></g>'
        + '<circle cx="16" cy="5" r="2.5" fill="#FF3621"/><circle cx="24" cy="9" r="2.5" fill="#6366F1"/>'
        + '<circle cx="26" cy="16" r="2.5" fill="#4ECDC4"/><circle cx="24" cy="23" r="2.5" fill="#F59E0B"/>'
        + '<circle cx="16" cy="27" r="2.5" fill="#FF3621"/><circle cx="8" cy="23" r="2.5" fill="#6366F1"/>'
        + '<circle cx="6" cy="16" r="2.5" fill="#4ECDC4"/><circle cx="8" cy="9" r="2.5" fill="#F59E0B"/>'
        + '<g transform="translate(16,16)"><path d="M0-5 L4-2.5 L0 0 L-4-2.5Z" fill="#FF3621"/>'
        + '<path d="M0-2 L4 .5 L0 3 L-4 .5Z" fill="#FF3621" opacity=".85"/>'
        + '<path d="M0 1 L4 3.5 L0 6 L-4 3.5Z" fill="#FF3621" opacity=".7"/></g></svg>';

    // =====================================================
    // DOM helpers
    // =====================================================

    function el(id)          { return document.getElementById(id); }
    function popupEl()       { return el('assistantPopup'); }
    function messagesEl()    { return el('assistantMessages'); }
    function inputEl()       { return el('assistantInput'); }
    function sendBtn()       { return el('assistantSendBtn'); }
    function clearBtn()      { return el('assistantClearBtn'); }
    function toggleBtn()     { return el('mapToggleAssistant'); }
    function closeBtn()      { return el('assistantPopupClose'); }

    // =====================================================
    // Toggle floating popup
    // =====================================================

    function toggleAssistant() {
        const popup = popupEl();
        if (!popup) return;

        const isVisible = getComputedStyle(popup).display !== 'none';
        const opening = !isVisible;
        popup.style.display = opening ? 'flex' : 'none';

        const btn = toggleBtn();
        if (btn) {
            btn.classList.toggle('active', opening);
            btn.setAttribute('aria-expanded', opening ? 'true' : 'false');
        }

        if (opening) {
            init();
            const inp = inputEl();
            if (inp) inp.focus();
        }
    }

    function closeAssistant() {
        const popup = popupEl();
        if (popup) popup.style.display = 'none';

        const btn = toggleBtn();
        if (btn) {
            btn.classList.remove('active');
            btn.setAttribute('aria-expanded', 'false');
        }
    }

    // =====================================================
    // Drag-to-move
    // =====================================================

    function initDrag(popup) {
        const header = popup.querySelector('.assistant-popup-header');
        if (!header || header._dragInit) return;
        header._dragInit = true;

        let dragging = false;
        let startX, startY, origLeft, origTop;

        header.addEventListener('mousedown', (e) => {
            if (e.target.closest('button')) return;
            dragging = true;
            startX = e.clientX;
            startY = e.clientY;

            const parent = popup.offsetParent || document.body;
            const rect = popup.getBoundingClientRect();
            const parentRect = parent.getBoundingClientRect();
            origLeft = rect.left - parentRect.left;
            origTop = rect.top - parentRect.top;

            popup.style.left = origLeft + 'px';
            popup.style.top = origTop + 'px';
            popup.style.bottom = 'auto';
            popup.style.right = 'auto';

            header.style.cursor = 'grabbing';
            e.preventDefault();
        });

        document.addEventListener('mousemove', (e) => {
            if (!dragging) return;
            const parent = popup.offsetParent || document.body;
            const parentRect = parent.getBoundingClientRect();

            let newLeft = origLeft + (e.clientX - startX);
            let newTop = origTop + (e.clientY - startY);

            newLeft = Math.max(0, Math.min(newLeft, parentRect.width - popup.offsetWidth));
            newTop = Math.max(0, Math.min(newTop, parentRect.height - popup.offsetHeight));

            popup.style.left = newLeft + 'px';
            popup.style.top = newTop + 'px';
        });

        document.addEventListener('mouseup', () => {
            if (!dragging) return;
            dragging = false;
            header.style.cursor = '';
        });
    }

    // =====================================================
    // Message rendering
    // =====================================================

    function hideWelcome() {
        const w = messagesEl()?.querySelector('.assistant-welcome');
        if (w) w.style.display = 'none';
    }

    function formatStepLabel(step) {
        let args = {};
        try { args = JSON.parse(step.args || '{}'); } catch (_) { args = {}; }
        switch (step.tool) {
            case 'get_ontology_classes': return 'Checked entities in this context';
            case 'get_ontology_properties': return 'Checked relationships in this context';
            case 'find_entity_matches': return `Searched other contexts for "${args.name || ''}"`;
            case 'link_entity_from_context': return `Linked ${args.entity_name || ''} from ${args.source_domain || ''} v${args.source_version || ''}`;
            case 'copy_entity_from_context': return `Copied ${args.entity_name || ''} from ${args.source_domain || ''} v${args.source_version || ''}`;
            case 'add_entity': return `Created entity "${args.name || ''}"`;
            case 'remove_entity': return `Removed entity "${args.name || ''}"`;
            case 'rename_entity': return `Renamed "${args.old_name || ''}" → "${args.new_name || ''}"`;
            default: return step.tool || 'Step';
        }
    }

    function appendMessage(role, text, extra) {
        const container = messagesEl();
        if (!container) return;
        hideWelcome();

        const div = document.createElement('div');
        const isUser = role === 'user';
        div.className = `assistant-msg ${isUser ? 'user-msg' : 'bot-msg'}`;

        const avatar = document.createElement('div');
        avatar.className = 'assistant-msg-avatar';
        avatar.innerHTML = isUser
            ? '<i class="bi bi-person-fill"></i>'
            : OB_ICON_SVG;

        const body = document.createElement('div');
        body.className = 'assistant-msg-body';

        if (!isUser && Array.isArray(extra?.trace) && extra.trace.length) {
            body.appendChild(buildTraceDetails(extra.trace, false));
        } else if (!isUser && Array.isArray(extra?.steps) && extra.steps.length) {
            const details = document.createElement('details');
            details.className = 'assistant-steps';
            const summary = document.createElement('summary');
            summary.textContent = `${extra.steps.length} step${extra.steps.length > 1 ? 's' : ''} taken`;
            details.appendChild(summary);
            const ul = document.createElement('ul');
            extra.steps.forEach(s => {
                const li = document.createElement('li');
                li.textContent = formatStepLabel(s);
                ul.appendChild(li);
            });
            details.appendChild(ul);
            body.appendChild(details);
        }

        if (isUser) {
            body.textContent = text;
        } else {
            const md = document.createElement('div');
            md.innerHTML = renderMarkdown(text);
            body.appendChild(md);
        }

        if (extra?.ontologyChanged) {
            const badge = document.createElement('div');
            badge.className = 'assistant-changed-badge';
            badge.innerHTML = '<i class="bi bi-check-circle-fill"></i> Ontology updated';
            body.appendChild(badge);
        }

        if (!isUser && extra?.options && Array.isArray(extra.options.options) && extra.options.options.length) {
            container.querySelectorAll('.assistant-option-btn').forEach(b => { b.disabled = true; });
            const wrap = document.createElement('div');
            wrap.className = 'assistant-options';
            const q = (extra.options.question || '').trim();
            if (q && !text.includes(q)) {
                const qEl = document.createElement('div');
                qEl.className = 'assistant-options-question';
                qEl.textContent = q;
                wrap.appendChild(qEl);
            }
            const list = document.createElement('div');
            list.className = 'assistant-options-list';
            extra.options.options.forEach(opt => {
                const btn = document.createElement('button');
                btn.type = 'button';
                const isCancel = /^(cancel|no\b|annuler|non\b)/i.test(opt);
                btn.className = `btn btn-sm ${isCancel ? 'btn-outline-secondary' : 'btn-outline-primary'} assistant-option-btn`;
                btn.textContent = opt;
                btn.addEventListener('click', () => {
                    list.querySelectorAll('button').forEach(b => { b.disabled = true; });
                    btn.classList.add('active');
                    sendMessage(opt);
                });
                list.appendChild(btn);
            });
            wrap.appendChild(list);
            body.appendChild(wrap);
        }

        div.appendChild(avatar);
        div.appendChild(body);
        container.appendChild(div);
        container.scrollTop = container.scrollHeight;
    }

    function appendError(text, trace) {
        const container = messagesEl();
        if (!container) return;
        hideWelcome();

        const div = document.createElement('div');
        div.className = 'assistant-msg bot-msg error-msg';

        const avatar = document.createElement('div');
        avatar.className = 'assistant-msg-avatar';
        avatar.innerHTML = '<i class="bi bi-exclamation-triangle-fill"></i>';
        avatar.style.background = 'var(--bs-danger, #dc3545)';

        const body = document.createElement('div');
        body.className = 'assistant-msg-body';
        if (Array.isArray(trace) && trace.length) {
            body.appendChild(buildTraceDetails(trace, false));
        }
        const msg = document.createElement('div');
        msg.textContent = text;
        body.appendChild(msg);

        div.appendChild(avatar);
        div.appendChild(body);
        container.appendChild(div);
        container.scrollTop = container.scrollHeight;
    }

    // =====================================================
    // Turn trace: model calls and tool calls, live and final
    // =====================================================

    function _parseJson(text) {
        try { return JSON.parse(text || '{}') || {}; } catch (_) { return {}; }
    }

    function _tokenCount(usage) {
        if (!usage) return 0;
        return (usage.prompt_tokens || 0) + (usage.completion_tokens || 0);
    }

    function _findRunning(trace, kind, name) {
        for (let i = trace.length - 1; i >= 0; i--) {
            const e = trace[i];
            if (e.kind === kind && e.status === 'running' && (name === undefined || e.name === name)) {
                return e;
            }
        }
        return null;
    }

    function _traceLabel(entry) {
        if (entry.kind === 'model') {
            if (entry.status === 'running') {
                return 'Model call #' + entry.iteration + ' — waiting for the model…';
            }
            const parts = ['Model replied in ' + (entry.ms / 1000).toFixed(1) + ' s'];
            parts.push(entry.toolCalls
                ? entry.toolCalls + ' tool call' + (entry.toolCalls > 1 ? 's' : '')
                : 'final answer');
            if (entry.finish === 'length') parts.push('output limit reached');
            const tokens = _tokenCount(entry.usage);
            if (tokens) parts.push(tokens.toLocaleString() + ' tokens');
            return parts.join(' · ');
        }
        const name = entry.name || 'tool';
        return entry.status === 'running'
            ? 'Calling ' + name + '…'
            : name + ' · ' + (entry.ms || 0) + ' ms';
    }

    function _traceIcon(entry) {
        if (entry.kind === 'model') {
            return entry.status === 'running' ? 'bi-hourglass-split' : 'bi-cpu';
        }
        return entry.status === 'running' ? 'bi-gear' : 'bi-check2';
    }

    function buildTraceList(trace) {
        const ul = document.createElement('ul');
        ul.className = 'assistant-trace-list';
        trace.forEach(entry => {
            const li = document.createElement('li');
            li.className = 'assistant-trace-item ' + entry.kind + ' ' + entry.status;
            const icon = document.createElement('i');
            icon.className = 'bi ' + _traceIcon(entry);
            const label = document.createElement('span');
            label.textContent = _traceLabel(entry);
            li.appendChild(icon);
            li.appendChild(label);
            ul.appendChild(li);
        });
        return ul;
    }

    function buildTraceDetails(trace, open) {
        const details = document.createElement('details');
        details.className = 'assistant-trace';
        details.open = !!open;
        const summary = document.createElement('summary');
        summary.textContent = 'Thinking process (' + trace.length + ' step' + (trace.length === 1 ? '' : 's') + ')';
        details.appendChild(summary);
        details.appendChild(buildTraceList(trace));
        return details;
    }

    /** Live bubble shown while a turn streams: trace panel + status line with a ticking timer. */
    function createLiveTurn() {
        const container = messagesEl();
        if (!container) return null;
        hideWelcome();

        const div = document.createElement('div');
        div.className = 'assistant-msg bot-msg';

        const avatar = document.createElement('div');
        avatar.className = 'assistant-msg-avatar';
        avatar.innerHTML = OB_ICON_SVG;

        const body = document.createElement('div');
        body.className = 'assistant-msg-body';

        const status = document.createElement('div');
        status.className = 'assistant-live-status';
        status.innerHTML =
            '<div class="assistant-thinking-dots"><span></span><span></span><span></span></div>' +
            '<span class="assistant-live-status-text">Starting…</span>';
        body.appendChild(status);

        div.appendChild(avatar);
        div.appendChild(body);
        container.appendChild(div);
        container.scrollTop = container.scrollHeight;

        const turn = {
            div,
            body,
            status,
            statusText: status.querySelector('.assistant-live-status-text'),
            trace: [],
            details: null,
            timer: null,
        };
        // Re-render every second so the elapsed time of a pending model call keeps moving.
        turn.timer = setInterval(() => renderLiveTurn(turn), 1000);
        return turn;
    }

    function _liveStatusText(turn) {
        const running = turn.trace.filter(e => e.status === 'running').pop();
        if (!running) return 'Working…';
        if (running.kind === 'model') {
            const secs = Math.round((Date.now() - running.startedAt) / 1000);
            return 'Waiting for the model… ' + secs + ' s';
        }
        return 'Running ' + (running.name || 'tool') + '…';
    }

    function renderLiveTurn(turn) {
        if (!turn || !turn.div.isConnected) return;
        const open = turn.details ? turn.details.open : true;
        const details = buildTraceDetails(turn.trace, open);
        details.classList.add('assistant-trace-live');
        if (turn.details) {
            turn.details.replaceWith(details);
        } else {
            turn.body.insertBefore(details, turn.status);
        }
        turn.details = details;
        turn.statusText.textContent = _liveStatusText(turn);
    }

    function applyLiveEvent(turn, event) {
        if (!turn) return;
        const info = _parseJson(event.content);
        if (event.step_type === 'model_request') {
            turn.trace.push({
                kind: 'model',
                status: 'running',
                iteration: info.iteration || turn.trace.length + 1,
                startedAt: Date.now(),
            });
        } else if (event.step_type === 'model_response') {
            const entry = _findRunning(turn.trace, 'model');
            if (entry) {
                Object.assign(entry, {
                    status: 'done',
                    ms: event.duration_ms || 0,
                    finish: info.finish_reason,
                    toolCalls: info.tool_calls || 0,
                    usage: info.usage,
                });
            }
        } else if (event.step_type === 'tool_call') {
            turn.trace.push({
                kind: 'tool',
                status: 'running',
                name: event.tool_name,
                args: event.content,
            });
        } else if (event.step_type === 'tool_result') {
            const patch = { status: 'done', ms: event.duration_ms || 0, result: event.content };
            const entry = _findRunning(turn.trace, 'tool', event.tool_name);
            if (entry) {
                Object.assign(entry, patch);
            } else {
                turn.trace.push(Object.assign({ kind: 'tool', name: event.tool_name }, patch));
            }
        }
        renderLiveTurn(turn);
    }

    function closeLiveTurn(turn) {
        if (!turn) return;
        clearInterval(turn.timer);
        turn.div.remove();
    }

    // =====================================================
    // API call
    // =====================================================

    async function sendMessage(text) {
        if (!text.trim() || isSending) return;
        isSending = true;
        updateSendButton();

        const inp = inputEl();
        if (inp) inp.disabled = true;

        appendMessage('user', text);
        conversationHistory.push({ role: 'user', content: text });

        const turn = createLiveTurn();

        try {
            const response = await fetch('/ontology/assistant/chat/stream', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    message: text,
                    history: conversationHistory.slice(-MAX_HISTORY),
                }),
                credentials: 'same-origin',
            });

            if (!response.ok || !response.body) {
                const errData = await response.json().catch(() => ({}));
                throw new Error(errData.message || errData.detail || ('Request failed (' + response.status + ')'));
            }

            let finalEvent = null;
            await readSseStream(response, (event) => {
                if (event.type === 'step') {
                    applyLiveEvent(turn, event);
                } else if (event.type === 'done') {
                    finalEvent = event;
                    return true;
                } else if (event.type === 'error') {
                    throw new Error(event.message || 'Ontology assistant failed');
                }
                return false;
            });

            closeLiveTurn(turn);
            if (!finalEvent) {
                throw new Error('Stream ended without a final response.');
            }

            appendMessage('assistant', finalEvent.reply, {
                ontologyChanged: finalEvent.ontology_changed,
                options: finalEvent.options || null,
                steps: finalEvent.steps || [],
                trace: turn ? turn.trace : [],
            });
            conversationHistory.push({ role: 'assistant', content: finalEvent.reply });

            if (finalEvent.ontology_changed && finalEvent.config) {
                refreshOntologyUI(finalEvent.config);
            }
        } catch (err) {
            closeLiveTurn(turn);
            const prefix = err instanceof TypeError ? 'Network error: ' : '';
            appendError(prefix + err.message, turn ? turn.trace : []);
        } finally {
            isSending = false;
            const inp2 = inputEl();
            if (inp2) { inp2.disabled = false; inp2.focus(); }
            updateSendButton();
        }
    }

    // =====================================================
    // Refresh ontology state + map after mutation
    // =====================================================

    function refreshOntologyUI(config) {
        if (typeof OntologyState !== 'undefined') {
            OntologyState.config = config;
            OntologyState.loaded = true;
        }

        if (typeof updateClassesList === 'function') updateClassesList();
        if (typeof updatePropertiesList === 'function') updatePropertiesList();

        if (typeof initOntologyMap === 'function') {
            initOntologyMap();
        }

        if (typeof window.autoValidateOntology === 'function') {
            window.autoValidateOntology();
        }

        console.log('[OntologyAssistant] UI refreshed — classes=%d, properties=%d',
            config.classes?.length || 0, config.properties?.length || 0);
    }

    // =====================================================
    // Clear conversation
    // =====================================================

    function clearConversation() {
        conversationHistory = [];
        const container = messagesEl();
        if (!container) return;
        const welcome = container.querySelector('.assistant-welcome');
        if (welcome) {
            welcome.style.display = '';
        }
        Array.from(container.children).forEach(child => {
            if (!child.classList.contains('assistant-welcome')) child.remove();
        });
    }

    // =====================================================
    // Input helpers
    // =====================================================

    function autoResize() {
        const inp = inputEl();
        if (!inp) return;
        inp.style.height = 'auto';
        inp.style.height = Math.min(inp.scrollHeight, 100) + 'px';
    }

    function updateSendButton() {
        const btn = sendBtn();
        const inp = inputEl();
        if (btn && inp) btn.disabled = !inp.value.trim() || isSending;
    }

    function bindSuggestions() {
        document.querySelectorAll('.assistant-suggestion').forEach(btn => {
            btn.addEventListener('click', function () {
                const msg = this.getAttribute('data-message');
                if (!msg) return;
                const inp = inputEl();
                if (inp) inp.value = '';
                sendMessage(msg);
                autoResize();
                updateSendButton();
            });
        });
    }

    // =====================================================
    // Horizontal resize (width only)
    // =====================================================

    const MIN_PANE_WIDTH = 280;
    const PANE_EDGE_MARGIN = 16;

    function initResize(popup) {
        if (!popup) return;
        const handle = popup.querySelector('.assistant-popup-resize-handle');
        if (!handle || handle._resizeInit) return;
        handle._resizeInit = true;

        let resizing = false;
        let startX = 0;
        let startWidth = 0;

        handle.addEventListener('mousedown', (e) => {
            resizing = true;
            startX = e.clientX;
            startWidth = popup.offsetWidth;
            handle.classList.add('active');
            document.body.style.cursor = 'col-resize';
            document.body.style.userSelect = 'none';
            e.preventDefault();
        });

        document.addEventListener('mousemove', (e) => {
            if (!resizing) return;
            const parent = popup.offsetParent || document.body;
            const maxWidth = Math.max(MIN_PANE_WIDTH, (parent.clientWidth || 900) - PANE_EDGE_MARGIN);
            const newWidth = startWidth + (e.clientX - startX);
            const clampedWidth = Math.max(MIN_PANE_WIDTH, Math.min(maxWidth, newWidth));
            popup.style.width = clampedWidth + 'px';
        });

        document.addEventListener('mouseup', () => {
            if (!resizing) return;
            resizing = false;
            handle.classList.remove('active');
            document.body.style.cursor = '';
            document.body.style.userSelect = '';
        });

        handle.addEventListener('dblclick', () => {
            popup.style.width = '';
        });
    }

    // =====================================================
    // Initialization (called once)
    // =====================================================

    function init() {
        if (initialized) return;

        const inp = inputEl();
        const sBtn = sendBtn();
        const cBtn = clearBtn();

        if (!inp) return;
        initialized = true;

        initResize(popupEl());

        inp.addEventListener('input', () => { autoResize(); updateSendButton(); });
        inp.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
                e.preventDefault();
                const txt = inp.value.trim();
                if (txt) { sendMessage(txt); inp.value = ''; autoResize(); updateSendButton(); }
            }
        });

        if (sBtn) {
            sBtn.addEventListener('click', () => {
                const txt = (inputEl()?.value || '').trim();
                if (txt) { sendMessage(txt); if (inputEl()) inputEl().value = ''; autoResize(); updateSendButton(); }
            });
        }

        if (cBtn) cBtn.addEventListener('click', clearConversation);

        bindSuggestions();
        updateSendButton();
    }

    // =====================================================
    // Keep FAB/popup clear of the right detail panel
    // =====================================================

    function initPanelOffsetWatcher() {
        const mapContainer = document.getElementById('ontology-map-wrapper');
        if (!mapContainer) return;

        const cardBody = mapContainer.closest('.card-body');
        if (!cardBody) return;

        // The panel is a permanent part of the layout, so the offset tracks its
        // measured width rather than an open/closed state.
        function updateOffset() {
            const panel = mapContainer.querySelector('.shared-detail-panel');
            const handle = mapContainer.querySelector('.detail-panel-resize-handle');
            const pw = (panel && panel.offsetWidth) || 0;
            const hw = (handle && handle.offsetWidth) || 0;
            cardBody.style.setProperty('--ob-panel-offset', (pw + hw) + 'px');
        }

        // The panel now exists before this runs, and the section may still be
        // hidden (width 0) at that point, so watch it from the start rather
        // than only when it gets appended.
        function watchPanel() {
            const panel = mapContainer.querySelector('.shared-detail-panel');
            if (panel && !panel._resizeObs) {
                panel._resizeObs = new ResizeObserver(updateOffset);
                panel._resizeObs.observe(panel);
            }
            updateOffset();
        }

        new MutationObserver(updateOffset).observe(mapContainer, {
            attributes: true, attributeFilter: ['class']
        });

        new MutationObserver(watchPanel).observe(mapContainer, { childList: true });

        watchPanel();
    }

    document.addEventListener('DOMContentLoaded', () => {
        const tBtn = toggleBtn();
        if (tBtn) {
            if (window.isActiveVersion === false) {
                tBtn.style.display = 'none';
            } else {
                tBtn.addEventListener('click', toggleAssistant);
            }
        }

        const cBtn = closeBtn();
        if (cBtn) cBtn.addEventListener('click', closeAssistant);

        initPanelOffsetWatcher();
    });

    window.initOntologyAssistant = init;
})();
