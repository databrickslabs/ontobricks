# Third-Party Licenses

This folder contains the license files for all external libraries used by OntoBricks.

---

## JavaScript / CSS Libraries

| Library | Version | License | File |
|---------|---------|---------|------|
| Bootstrap | 5.3.2 | MIT | [javascript/bootstrap-LICENSE.txt](javascript/bootstrap-LICENSE.txt) |
| Bootstrap Icons | 1.11.2 | MIT | [javascript/bootstrap-icons-LICENSE.txt](javascript/bootstrap-icons-LICENSE.txt) |
| Chart.js | 4.x | MIT | [javascript/chartjs-LICENSE.txt](javascript/chartjs-LICENSE.txt) |
| D3.js | 7.x | ISC | [javascript/d3-LICENSE.txt](javascript/d3-LICENSE.txt) |
| DOMPurify | 3.4.17 | MPL-2.0 OR Apache-2.0 (used under Apache-2.0) | [javascript/dompurify-LICENSE.txt](javascript/dompurify-LICENSE.txt) |
| GraphiQL | 3.x | MIT | [javascript/graphiql-LICENSE.txt](javascript/graphiql-LICENSE.txt) |
| Graphology | 0.26.0 | MIT | [javascript/graphology-LICENSE.txt](javascript/graphology-LICENSE.txt) |
| Graphology Library | 0.8.0 | MIT | [javascript/graphology-library-LICENSE.txt](javascript/graphology-library-LICENSE.txt) |
| Grid.js | 6.2.0 | MIT | [javascript/gridjs-LICENSE.txt](javascript/gridjs-LICENSE.txt) |
| Marked | 15.0.12 | MIT | [javascript/marked-LICENSE.txt](javascript/marked-LICENSE.txt) |
| React / ReactDOM | 18.x | MIT | [javascript/react-LICENSE.txt](javascript/react-LICENSE.txt) |
| Sigma.js | 3.0.2 | MIT | [javascript/sigma-LICENSE.txt](javascript/sigma-LICENSE.txt) |

## Python Libraries (Main Application)

| Library | Version | License | File |
|---------|---------|---------|------|
| aiofiles | >=23.0.0 | Apache-2.0 | [python/aiofiles-LICENSE.txt](python/aiofiles-LICENSE.txt) |
| APScheduler | >=3.10,<4 | MIT | [python/apscheduler-LICENSE.txt](python/apscheduler-LICENSE.txt) |
| Databricks SDK | >=0.20.0 | Apache-2.0 | [python/databricks-sdk-LICENSE.txt](python/databricks-sdk-LICENSE.txt) |
| databricks-sql-connector (`[kernel]` extra, adds `databricks-sql-kernel`, Apache-2.0) | >=4.7.0 | Apache-2.0 | [python/databricks-sql-connector-LICENSE.txt](python/databricks-sql-connector-LICENSE.txt) |
| FastAPI | >=0.129.0 | MIT | [python/fastapi-LICENSE.txt](python/fastapi-LICENSE.txt) |
| ItsDangerous | >=2.1.0 | BSD-3-Clause | [python/itsdangerous-LICENSE.txt](python/itsdangerous-LICENSE.txt) |
| Jinja2 | >=3.1.0 | BSD-3-Clause | [python/jinja2-LICENSE.txt](python/jinja2-LICENSE.txt) |
| MLflow | >=3.18.0 | Apache-2.0 | [python/mlflow-LICENSE.txt](python/mlflow-LICENSE.txt) |
| neo4j (Bolt driver) | >=5.0 | Apache-2.0 (parts under PSF-2.0) | [python/neo4j-LICENSE.txt](python/neo4j-LICENSE.txt) |
| NetworkX | >=3.0 | BSD-3-Clause | [python/networkx-LICENSE.txt](python/networkx-LICENSE.txt) |
| OWL-RL | >=7.1.1 | W3C-20150513 (W3C Software Notice and Document License) | [python/owlrl-LICENSE.txt](python/owlrl-LICENSE.txt) |
| PyArrow | >=23.0.1 | Apache-2.0 | [python/pyarrow-LICENSE.txt](python/pyarrow-LICENSE.txt) |
| Pydantic | >=2.5.0 | MIT | [python/pydantic-LICENSE.txt](python/pydantic-LICENSE.txt) |
| Pydantic Settings | >=2.14.2 | MIT | [python/pydantic-settings-LICENSE.txt](python/pydantic-settings-LICENSE.txt) |
| pySHACL | >=0.26.0 | Apache-2.0 | [python/pyshacl-LICENSE.txt](python/pyshacl-LICENSE.txt) |
| python-dotenv | >=1.2.2 | BSD-3-Clause | [python/python-dotenv-LICENSE.txt](python/python-dotenv-LICENSE.txt) |
| python-multipart | >=0.0.30 | Apache-2.0 | [python/python-multipart-LICENSE.txt](python/python-multipart-LICENSE.txt) |
| RDFLib | >=7.6.0 | BSD-3-Clause | [python/rdflib-LICENSE.txt](python/rdflib-LICENSE.txt) |
| Requests | >=2.33.0 | Apache-2.0 | [python/requests-LICENSE.txt](python/requests-LICENSE.txt) |
| Starlette | >=1.3.1 | BSD-3-Clause | [python/starlette-LICENSE.txt](python/starlette-LICENSE.txt) |
| Strawberry GraphQL | >=0.327.2 | MIT | [python/strawberry-graphql-LICENSE.txt](python/strawberry-graphql-LICENSE.txt) |
| Uvicorn | >=0.27.0 | BSD-3-Clause | [python/uvicorn-LICENSE.txt](python/uvicorn-LICENSE.txt) |
| scikit-learn | (transitive via MLflow) | BSD-3-Clause | [python/scikit-learn-LICENSE.txt](python/scikit-learn-LICENSE.txt) |
| SciPy | (transitive via MLflow) | BSD-3-Clause | [python/scipy-LICENSE.txt](python/scipy-LICENSE.txt) |

## Python Libraries (Lakebase Registry)

> Install with `uv sync --frozen --extra lakebase`. Required for the Lakebase (Postgres) registry since v0.4.0.
> **Copyleft notice:** the psycopg packages are licensed under the LGPL-3.0. OntoBricks uses them unmodified, as separately installed, dynamically imported libraries (not vendored or statically linked), which is compatible with commercial use. The `psycopg-binary` wheels also bundle `libpq` (PostgreSQL License) and OpenSSL (Apache-2.0).

| Library | Version | License | File |
|---------|---------|---------|------|
| psycopg (incl. `psycopg-binary`) | >=3.2.0 | LGPL-3.0-only | [python/psycopg-LICENSE.txt](python/psycopg-LICENSE.txt) |
| psycopg-pool | >=3.2.0 | LGPL-3.0-only | [python/psycopg-LICENSE.txt](python/psycopg-LICENSE.txt) |

## Python Libraries (MCP Server)

| Library | Version | License | File |
|---------|---------|---------|------|
| FastMCP | >=3.4.10 | Apache-2.0 | [python/fastmcp-LICENSE.txt](python/fastmcp-LICENSE.txt) |
| HTTPX | >=0.25.0 | BSD-3-Clause | [python/httpx-LICENSE.txt](python/httpx-LICENSE.txt) |
| cryptography | >=50.0.0 | Apache-2.0 / BSD-3-Clause | [python/cryptography-LICENSE.txt](python/cryptography-LICENSE.txt) |

> FastAPI, Uvicorn, Pydantic, and Databricks SDK are also used by the MCP server; their licenses are listed in the main application section above.

## Python Libraries (Transitive Security Floors)

> Pinned in `[tool.uv] constraint-dependencies` of `pyproject.toml` and `src/mcp-server/pyproject.toml`. Installed transitively through the libraries above; the floors keep them on patched releases. Build tooling (pip, setuptools) is excluded because it is not a runtime dependency.
> **Copyleft notice:** `certifi` is licensed under MPL-2.0 (file-level weak copyleft). OntoBricks uses it unmodified as an installed library, which is compatible with commercial use.

| Library | Version | License | File |
|---------|---------|---------|------|
| aiohttp | >=3.14.4 | Apache-2.0 AND MIT (bundled llhttp) | [python/aiohttp-LICENSE.txt](python/aiohttp-LICENSE.txt) |
| anyio | >=4.14.2 | MIT | [python/anyio-LICENSE.txt](python/anyio-LICENSE.txt) |
| authlib | >=1.9.1 | BSD-3-Clause | [python/authlib-LICENSE.txt](python/authlib-LICENSE.txt) |
| certifi | >=2026.10.19 | MPL-2.0 (file-level copyleft, used unmodified) | [python/certifi-LICENSE.txt](python/certifi-LICENSE.txt) |
| click | >=8.3.3 | BSD-3-Clause | [python/click-LICENSE.txt](python/click-LICENSE.txt) |
| dnspython | >=2.9.2 | ISC | [python/dnspython-LICENSE.txt](python/dnspython-LICENSE.txt) |
| filelock | >=4.3.0 | MIT | [python/filelock-LICENSE.txt](python/filelock-LICENSE.txt) |
| GitPython | >=3.2.1 | BSD-3-Clause | [python/gitpython-LICENSE.txt](python/gitpython-LICENSE.txt) |
| graphql-core | >=3.3.1 | MIT | [python/graphql-core-LICENSE.txt](python/graphql-core-LICENSE.txt) |
| idna | >=3.13 | BSD-3-Clause | [python/idna-LICENSE.txt](python/idna-LICENSE.txt) |
| joserfc | >=1.7.6 | BSD-3-Clause | [python/joserfc-LICENSE.txt](python/joserfc-LICENSE.txt) |
| Mako | >=1.4.2 | MIT | [python/mako-LICENSE.txt](python/mako-LICENSE.txt) |
| mcp (Model Context Protocol SDK) | >=1.30.0 | MIT | [python/mcp-LICENSE.txt](python/mcp-LICENSE.txt) |
| msgpack | >=1.2.3 | Apache-2.0 | [python/msgpack-LICENSE.txt](python/msgpack-LICENSE.txt) |
| multidict | >=6.9.1 | Apache-2.0 | [python/multidict-LICENSE.txt](python/multidict-LICENSE.txt) |
| oauthlib | >=4.0.1 | BSD-3-Clause | [python/oauthlib-LICENSE.txt](python/oauthlib-LICENSE.txt) |
| opentelemetry-api | >=1.45.2 | Apache-2.0 | [python/opentelemetry-api-LICENSE.txt](python/opentelemetry-api-LICENSE.txt) |
| Pillow | >=13.0.0 | MIT-CMU (HPND) | [python/pillow-LICENSE.txt](python/pillow-LICENSE.txt) |
| pyasn1 | >=0.6.5 | BSD-2-Clause | [python/pyasn1-LICENSE.txt](python/pyasn1-LICENSE.txt) |
| PyJWT | >=2.15.0 | MIT | [python/pyjwt-LICENSE.txt](python/pyjwt-LICENSE.txt) |
| Pygments | >=2.20.0 | BSD-2-Clause | [python/pygments-LICENSE.txt](python/pygments-LICENSE.txt) |
| sqlparse | >=0.6.0 | BSD-3-Clause | [python/sqlparse-LICENSE.txt](python/sqlparse-LICENSE.txt) |
| urllib3 | >=2.8.0 | MIT | [python/urllib3-LICENSE.txt](python/urllib3-LICENSE.txt) |
| Werkzeug | >=3.1.9 | BSD-3-Clause | [python/werkzeug-LICENSE.txt](python/werkzeug-LICENSE.txt) |
| FastMCP Slim (same project as FastMCP, no separate license file in the wheel) | >=3.4.10 | Apache-2.0 | [python/fastmcp-LICENSE.txt](python/fastmcp-LICENSE.txt) |

## Fonts

| Font | License | File |
|------|---------|------|
| JetBrains Mono / Outfit (Google Fonts) | SIL OFL 1.1 | [fonts/google-fonts-LICENSE.txt](fonts/google-fonts-LICENSE.txt) |

## Bundled RDF Vocabularies

Read-only import modules offered in Studio *Add Entity → Reuse existing → Standard vocabularies* (issue #287). Files: `src/resources/vocabularies/`, rebuilt with `scripts/_internal/_vendor-vocabularies.py` (pinned URL + SHA-256). Each file starts with a header naming its source, checksum, license and changes. The license texts are in that folder, not here, because `licenses/` is not deployed with the app.

| Vocabulary | Version | Source | License | Changes by OntoBricks | File |
|------------|---------|--------|---------|-----------------------|------|
| SKOS (Simple Knowledge Organization System) | W3C Recommendation 2009-08-18 | https://www.w3.org/2009/08/skos-reference/skos.rdf | W3C Document License (2023) | Converted from RDF/XML to Turtle; 23 `rdfs:comment` triples appended, copied verbatim from `skos:definition` | [w3c-document-license-2023.txt](../src/resources/vocabularies/w3c-document-license-2023.txt) |
| DCMI Metadata Terms (DCTERMS) | 2020-01-20 | https://www.dublincore.org/specifications/dublin-core/dcmi-terms/dublin_core_terms.ttl | CC BY 4.0 (DCMI Schema Use Notice) | None: upstream triples unchanged (header comment only) | [dcterms-CC-BY-4.0-LICENSE.txt](../src/resources/vocabularies/dcterms-CC-BY-4.0-LICENSE.txt) |
| PROV-O (The PROV Ontology) | W3C Recommendation 2013-04-30 | https://www.w3.org/ns/prov-o.ttl | W3C Document License (2023) | 23 `rdfs:comment` triples appended, copied verbatim from the vocabulary's own definitions (`prov:definition`, `prov:editorsDefinition`, or the definition of the term named by `prov:sharesDefinitionWith` / `prov:qualifiedForm`) | [w3c-document-license-2023.txt](../src/resources/vocabularies/w3c-document-license-2023.txt) |

`skos.rdf` and `prov-o.ttl` carry no license statement of their own; the Recommendations that publish them (SKOS Reference and PROV-O) link to the W3C Document License. It allows derivative works in software that implements the specification, provided its notice is included, and prohibits publishing derivative works for use as a technical specification. The notices are in the file headers and in the license file; the DCMI notice is in `NOTICE.txt` and `docs/user-guide.md`.

---

## License Summary

| License Type | Libraries |
|-------------|-----------|
| **MIT** | Bootstrap, Bootstrap Icons, Chart.js, GraphiQL, Graphology, Graphology Library, Grid.js, Marked, React/ReactDOM, Sigma.js, APScheduler, FastAPI, Pydantic, Pydantic Settings, Strawberry GraphQL, Mako, mcp, PyJWT, filelock, urllib3, anyio, graphql-core |
| **ISC** | D3.js, dnspython |
| **BSD-3-Clause** | HTTPX, ItsDangerous, Jinja2, NetworkX, python-dotenv, RDFLib, scikit-learn, SciPy, Starlette, Uvicorn, click, GitPython, idna, joserfc, oauthlib, sqlparse, Werkzeug, authlib |
| **BSD-2-Clause** | pyasn1, Pygments |
| **MIT-CMU (HPND)** | Pillow |
| **MPL-2.0** (file-level copyleft, used unmodified) | certifi |
| **Apache-2.0** | aiofiles, cryptography, Databricks SDK, databricks-sql-connector (and databricks-sql-kernel), FastMCP (and FastMCP Slim), MLflow, neo4j, PyArrow, pySHACL, python-multipart, Requests, msgpack, multidict, opentelemetry-api, aiohttp (with MIT) |
| **MPL-2.0 OR Apache-2.0** | DOMPurify (used under Apache-2.0) |
| **LGPL-3.0-only** | psycopg, psycopg-pool, psycopg-binary (unmodified, dynamically linked — see Lakebase section) |
| **W3C-20150513** (W3C Software Notice and Document License) | OWL-RL |
| **W3C Document License (2023)** | SKOS, PROV-O (bundled vocabularies) |
| **CC BY 4.0** | DCMI Metadata Terms (bundled vocabulary) |
| **SIL OFL 1.1** | JetBrains Mono, Outfit (Google Fonts) |

All dependencies use open-source licenses compatible with commercial use. Apart from the LGPL-3.0 psycopg packages and the MPL-2.0 certifi package (both used unmodified as external libraries), all licenses are permissive. No new strong-copyleft (GPL/AGPL) dependency was added in this release.
