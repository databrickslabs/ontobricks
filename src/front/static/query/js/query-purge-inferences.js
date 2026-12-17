/**
 * Shared purge action for generated reasoning and cohort graph triples.
 */
const InferencePurgeModule = {
    busy: false,

    async purge(button) {
        if (this.busy) return;
        if (window.OB && typeof window.OB.canRefreshGraph === 'function'
                && !window.OB.canRefreshGraph()) {
            showNotification(
                'Purge overrides is unavailable — builder access and graph refresh permission are required.',
                'warning'
            );
            return;
        }

        this._setBusy(true, 'Loading overrides…');
        try {
            const status = await this._loadStatus();
            if (!status.purge_supported) {
                showNotification(
                    'The active graph backend cannot safely purge overrides.',
                    'warning'
                );
                return;
            }
            const graphName = this._escapeHtml(
                status.graph_name || button?.dataset.graphName || 'the active graph'
            );
            const count = Number(status.materialized_inference_count || 0);
            const countLabel = count.toLocaleString();
            const confirmed = await showConfirmDialog({
                title: 'Purge overrides?',
                message: `This will delete ${countLabel} derived overrides `
                    + `(reasoning and cohorts) from ${graphName}.`,
                detailHtml: 'Mapped source triples and external Delta/UC outputs are preserved.',
                confirmText: 'Purge',
                confirmClass: 'btn-danger',
                icon: 'trash',
            });
            if (!confirmed) return;

            this._setBusy(true, 'Purging overrides…');
            const response = await fetch('/dtwin/reasoning/inferred', {
                method: 'DELETE',
                credentials: 'include',
            });
            const data = await response.json();
            if (!response.ok || !data.success || !data.task_id) {
                throw new Error(data.message || 'Purge failed');
            }
            if (typeof refreshTasks === 'function') refreshTasks();
            const task = await waitForTask(data.task_id);
            const purged = (task.result && task.result.purged_count) || 0;
            this._clearReasoningResult();
            this._publishCount(0);
            showNotification(
                `Purged ${Number(purged).toLocaleString()} derived overrides.`,
                'success'
            );
            if (typeof checkTripleStoreStatus === 'function') {
                await checkTripleStoreStatus(true);
            }
            if (window.InferredBreakdownModule && typeof window.InferredBreakdownModule.load === 'function') {
                window.InferredBreakdownModule.load();
            }
        } catch (error) {
            showNotification(error.message || 'Purge failed.', 'error');
        } finally {
            this._setBusy(false);
        }
    },

    async _loadStatus() {
        const response = await fetch('/dtwin/reasoning/inferred', {
            method: 'GET',
            credentials: 'include',
        });
        const data = await response.json();
        if (!response.ok || !data.success) {
            throw new Error(data.message || 'Could not load inference count');
        }
        return data;
    },

    _publishCount(count) {
        document.querySelectorAll('[data-materialized-inference-count]')
            .forEach((element) => {
                element.textContent = Number(count || 0).toLocaleString();
            });
    },

    _setBusy(busy, label = 'Purging overrides…') {
        this.busy = busy;
        const spinnerHtml = '<span class="spinner-border spinner-border-sm" role="status" aria-hidden="true"></span>';
        document.querySelectorAll('.js-purge-inferences-btn').forEach((button) => {
            button.disabled = busy;
            if (busy) {
                button.setAttribute('aria-busy', 'true');
                if (button.dataset.obOriginalHtml === undefined) {
                    button.dataset.obOriginalHtml = button.innerHTML;
                }
                if (button.classList.contains('dropdown-item')) {
                    const iconEl = button.querySelector('.ob-dbx-menu-icon');
                    const labelEl = button.querySelector('.ob-dbx-menu-label');
                    if (iconEl) iconEl.innerHTML = spinnerHtml;
                    if (labelEl) labelEl.textContent = label;
                    const toggle = button.closest('.dropdown')?.querySelector('.ob-dbx-menu-toggle');
                    if (toggle) {
                        if (toggle.dataset.obOriginalHtml === undefined) {
                            toggle.dataset.obOriginalHtml = toggle.innerHTML;
                            toggle.dataset.obOriginalTitle = toggle.title || '';
                        }
                        toggle.disabled = true;
                        toggle.setAttribute('aria-busy', 'true');
                        toggle.title = label;
                        toggle.innerHTML = spinnerHtml;
                    }
                } else {
                    button.innerHTML = `<span class="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>${this._escapeHtml(label)}`;
                }
            } else {
                button.removeAttribute('aria-busy');
                if (button.dataset.obOriginalHtml !== undefined) {
                    button.innerHTML = button.dataset.obOriginalHtml;
                    delete button.dataset.obOriginalHtml;
                }
                const toggle = button.closest('.dropdown')?.querySelector('.ob-dbx-menu-toggle');
                if (toggle && toggle.dataset.obOriginalHtml !== undefined) {
                    toggle.disabled = false;
                    toggle.removeAttribute('aria-busy');
                    toggle.innerHTML = toggle.dataset.obOriginalHtml;
                    delete toggle.dataset.obOriginalHtml;
                    if (toggle.dataset.obOriginalTitle !== undefined) {
                        toggle.title = toggle.dataset.obOriginalTitle;
                        delete toggle.dataset.obOriginalTitle;
                    }
                }
            }
        });
    },

    _clearReasoningResult() {
        if (typeof ReasoningModule === 'undefined') return;
        ReasoningModule._inferredData = [];
        ReasoningModule._inferredPage = 0;
        ReasoningModule._updateTabBadges(0);
        ReasoningModule._refreshInferredPane();
        document.getElementById('materializePanel')?.classList.add('d-none');
    },

    _escapeHtml(value) {
        const element = document.createElement('div');
        element.textContent = String(value || '');
        return element.innerHTML;
    },

    init() {
        document.querySelectorAll('.js-purge-inferences-btn').forEach((button) => {
            button.addEventListener('click', () => this.purge(button));
        });
    },
};

window.InferencePurgeModule = InferencePurgeModule;
document.addEventListener('DOMContentLoaded', () => InferencePurgeModule.init());
