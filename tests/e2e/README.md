# E2E Tests — `tests/e2e/`

Playwright-based browser tests (Layer 2) that run against a live Uvicorn
server.  Every test interacts with the application exactly as a browser
would — real HTTP, real DOM, real JavaScript execution.

## How it works

`conftest.py` spins up a fresh Uvicorn subprocess on **port 18765** before
the session starts and tears it down afterwards.  The subprocess inherits
mock Databricks credentials so no real cloud connectivity is required:

```
DATABRICKS_HOST=https://test.databricks.com
DATABRICKS_TOKEN=test-token
DATABRICKS_SQL_WAREHOUSE_ID=test-warehouse
```

> **Port conflict** — if port 18765 is already in use (e.g. a stale process
> from a previous run), every test is skipped.  Run
> `lsof -i :18765` and kill the offender before re-running.

### Fixtures

| Fixture | Scope | Purpose |
|---|---|---|
| `_set_env` | session | Injects mock env vars before the server starts |
| `live_server` | session | Starts Uvicorn; yields the base URL `http://localhost:18765` |
| `browser_instance` | session | Launches a headless Chromium browser (Playwright) |
| `page` | function | Creates a fresh browser context + page per test. Tests marked `needs_domain` (module `pytestmark` or per test) get a session domain seeded first, in local mode too — otherwise `/dtwin`, `/mapping`, `/ontology` and `/domain` 303 to Home and assertions run against the landing page |

## Running

```bash
# Full E2E suite
.venv/bin/python -m pytest tests/e2e/ -v

# Single sub-suite
.venv/bin/python -m pytest tests/e2e/ontology/ -v
.venv/bin/python -m pytest tests/e2e/security/ -v
```

---

## Directory layout

```
tests/e2e/
├── conftest.py          — server fixture, browser fixture, page fixture
├── api/                 — external REST API v1 contracts (/api/v1/*)
├── navigation/          — top-level routing, home page, about, URI resolve
├── settings/            — settings page UI + write / mutation API contracts
├── home/                — internal home/session/validation JSON API
├── mapping/             — mapping sidebar navigation + mapping API contracts
├── domain/              — domain sidebar navigation + domain API contracts
├── dtwin/               — digital twin sidebar + sync/SPARQL API contracts
├── registry/            — registry page smoke tests
├── help/                — help center modal + /api/help/docs endpoint
├── security/            — CSRF enforcement, permission middleware, access-denied
└── ontology/            — ontology feature (sidebar + CRUD + import + OWL export + axioms)
```

---

## Sub-suites

### `api/` — 16 tests

| File | Class | What it tests |
|---|---|---|
| `test_external_api_flows.py` | `TestApiV1Health` | `GET /api/v1/health` → 200, JSON, has `status` field |
| | `TestApiV1DomainsList` | `POST /api/v1/domains/list` → mounted, JSON, no 5xx |
| | `TestApiV1DomainEndpoints` | `POST /api/v1/domain/{info,ontology,classes,properties,mappings,r2rml}` — route contracts |
| | `TestApiV1Query` | `POST /api/v1/query/validate` valid + invalid SPARQL; `POST /api/v1/query/samples` |

---

### `navigation/` — 15 tests

| File | Class | What it tests |
|---|---|---|
| `test_navigation_flows.py` | `TestNavigation` | All 6 top-level routes load with correct `<title>`; navbar brand goes home; Settings page loads |
| | `TestHomePage` | Hero visible, domain panel present, 3 workflow cards, stat counters (`#classCount`, `#propCount`, `#mappingCount`) |
| | `TestAboutPage` | Body contains "OntoBricks" and "R2RML" |
| `test_resolve_flows.py` | `TestResolveRoute` | `/resolve` without URI → 4xx; `?uri=...` → not 5xx; path variant → not 5xx |

### `settings/` — 8 tests

| File | Class | What it tests |
|---|---|---|
| `test_settings_flows.py` | `TestSettingsPage` | Databricks tab visible, host display present, base-URI field non-empty, Save button enabled |
| `test_write_flows.py` | `TestSettingsSaveSessionOnly` | `POST /settings/save` host round-trips through `GET /settings/current` |
| | `TestSettingsSaveRouteContracts` | Route-contract checks (route mounted, CSRF honoured, error JSON-shaped) for `save-base-uri`, `set-default-emoji`, `save-registry-cache-ttl` |

### `mapping/` — 16 tests

| File | Class | What it tests |
|---|---|---|
| `test_mapping_flows.py` | `TestMappingNavigation` | Graph → Management sidebar order is Prepare → Overview (Mapping merged into Prepare: no `design`/`information`/`manual` items); Prepare tabs are Informations \| Visual \| List \| Runs \| Overrides and default to Prepare; legacy `/mapping/`, `?section=design`, `?section=information`, `?section=manual` land on `section=sync` with the right `tab` |
| | `TestMappingTabs` | Tab clicks sync `?tab=` and show the mapping toolbar / shared bottom panel on Visual and List only; the mapping summary is appended to the Informations tab, with Data Assets / Ontology as small lines in the Readiness Status; R2RML import/export on Visual/List; Auto-Map modal (skipped without an LLM endpoint); Prepare hosts the Diagnostics modal |
| | `TestVisualListSelectionSync` | With an injected two-class ontology: Visual is centered on render; clicking a Visual node selects the List row and vice versa; `selectInTree` expands collapsed parents |

### `domain/` — 6 tests

| File | Class | What it tests |
|---|---|---|
| `test_domain_flows.py` | `TestDomainSidebar` | All 4 sections (`information`, `metadata`, `documents`, `validation`) switch correctly; CSS `pointer-events:none` bypassed via JS |

### `dtwin/` — 9 tests

Merges the two previously separate Digital Twin test files.

| File | Class | What it tests |
|---|---|---|
| `test_dtwin_flows.py` | `TestDigitalTwinSidebar` | Sigma-graph section visible by default; Knowledge Graph sidebar link present |
| | `TestDigitalTwinSidebarParity` | All 6 sidebar sections (`insight`, `dataquality`, `reasoning`, `sigmagraph`, `graphql`, `chat`) reachable via `SidebarNav`; chat panel has an input element |

### `registry/` — 4 tests

| File | Class | What it tests |
|---|---|---|
| `test_registry_flows.py` | `TestRegistryPage` | `/registry/` loads; body non-empty; shared navbar renders; registry link exists on home page |

### `help/` — 8 tests

| File | Class | What it tests |
|---|---|---|
| `test_help_modal_flows.py` | `TestHelpModalPresence` | `#helpCenterToggle` visible; `#helpModal` in DOM; toggle adds `.show`; `#help-welcome` active by default |
| | `TestHelpDocsApi` | `GET /api/help/docs` → JSON `{categories}`; all catalogued slugs fetch to 200 with markdown; unknown slug → 404; path-traversal → 404 |

### `security/` — 9 tests

The E2E server subprocess starts **without** `CSRF_DISABLED` so CSRF is live.

| File | Class | What it tests |
|---|---|---|
| `test_access_denied_flows.py` | `TestAccessDeniedPage` | Default reason → 200; known reasons `app`, `domain`, `bootstrap` → 200; unknown reason `wizardly` → 200 (not 500) |
| `test_permissions_flows.py` | `TestCsrfEnforcement` | POST with wrong `X-CSRF-Token` → 403 `{"error":"csrf"}`; `/api/*` prefix is CSRF-exempt |
| | `TestPermissionMiddlewareShape` | `/access-denied` reachable; `/settings` accessible when no `DATABRICKS_APP_PORT` (admin default) |

### `ontology/` — 102 tests

Deep tests for the Ontology feature.

> **Session setup pattern** — `add_class` / `add_property` generate empty
> URIs when no `base_uri` is configured.  Multi-step tests that need a real
> URI seed the session via a single `POST /ontology/import-owl` call with an
> inline Turtle snippet.

| File | Tests | What it tests |
|---|---|---|
| `test_sidebar_flows.py` | 12 | All 11 sidebar sections switch correctly via click; wizard select-all checkbox present |
| `test_information_flows.py` | 22 | DOM fields; `load` API contract; `save` base_uri round-trip; `reset` clears session |
| `test_class_crud_flows.py` | 15 | Entities DOM; `add_class` → load; `update` / `delete` by imported URI; `get-loaded-ontology` |
| `test_property_crud_flows.py` | 15 | Relationships DOM; `add_property` → load; `update` / `delete` by imported URI |
| `test_import_flows.py` | 22 | Import tabs DOM (5 tabs + file inputs + industry checkboxes); `import-owl` session effect; `parse-owl` response shape; industry catalog APIs |
| `test_owl_export_flows.py` | 20 | OWL tab (Ontology → General) DOM buttons; `export-owl` empty→404/import→Turtle; `generate-owl` inline config; full import→export round-trip |

---

## Summary

| Sub-suite | Tests |
|---|---|
| `api/` | 16 |
| `navigation/` | 15 |
| `settings/` | 8 |
| `home/` | 12 |
| `mapping/` | 18 |
| `domain/` | 23 |
| `dtwin/` | 25 |
| `registry/` | 4 |
| `help/` | 8 |
| `security/` | 9 |
| `ontology/` | 119 |
| **Total** | **257** |
