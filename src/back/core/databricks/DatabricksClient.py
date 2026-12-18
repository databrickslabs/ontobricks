"""Databricks client facade.

``DatabricksClient`` composes every domain-specific service class
so that call sites that need "a bit of everything" can use a single
entry point.  Prefer importing the individual service classes directly
for narrower, more testable dependencies.
"""

from typing import Optional

from .DatabricksAuth import DatabricksAuth
from .SQLWarehouse import SQLWarehouse
from .StatementExecutionWarehouse import StatementExecutionWarehouse
from .uc import UnityCatalog, VolumeFileService
from .WorkspaceService import WorkspaceService
from .DashboardService import DashboardService
from .KnowledgePageService import KnowledgePageService
from .SecretsService import SecretsService


class DatabricksClient:
    """Thin facade that composes all Databricks service classes.

    Every sub-service is accessible as an attribute::

        client = DatabricksClient(host=…, token=…, warehouse_id=…)
        client.sql.execute_query("SELECT 1")
        client.catalog.get_catalogs()
        client.volumes.read_file("/Volumes/…")
        client.workspace.get_current_user_email()
        client.dashboards.get_dashboards()
    """

    def __init__(
        self,
        host: Optional[str] = None,
        token: Optional[str] = None,
        warehouse_id: Optional[str] = None,
        use_cloud_fetch: Optional[bool] = None,
        use_sea: Optional[bool] = None,
        on_behalf_of: bool = False,
    ) -> None:
        self.auth = DatabricksAuth(
            host=host,
            token=token,
            warehouse_id=warehouse_id,
            use_cloud_fetch=use_cloud_fetch,
            on_behalf_of=on_behalf_of,
            use_sea=use_sea,
        )
        if self.auth.is_app_mode and self.auth.use_kernel:
            self.sql = StatementExecutionWarehouse(self.auth)
        else:
            self.sql = SQLWarehouse(self.auth)
        self.catalog = UnityCatalog(self.auth)
        self.volumes = VolumeFileService(auth=self.auth)
        self.workspace = WorkspaceService(self.auth)
        self.dashboards = DashboardService(self.auth)
        self.knowledge_pages = KnowledgePageService(self.auth)
        self.secrets = SecretsService(self.auth)

    @property
    def host(self) -> str:
        return self.auth.host

    @property
    def token(self) -> str:
        return self.auth.token

    @property
    def warehouse_id(self) -> str:
        return self.auth.warehouse_id

    @property
    def is_app_mode(self) -> bool:
        return self.auth.is_app_mode

    def has_valid_auth(self) -> bool:
        return self.auth.has_valid_auth()

    def test_connection(self):
        return self.sql.test_connection()

    def execute_query(self, query):
        return self.sql.execute_query(query)

    def iter_rows(self, query, batch_size: int = 5000):
        """Stream warehouse query results as dict rows; see :meth:`SQLWarehouse.iter_rows`."""
        return self.sql.iter_rows(query, batch_size=batch_size)

    def execute_statement(self, statement):
        return self.sql.execute_statement(statement)

    def create_or_replace_view(self, catalog, schema, view_name, select_sql):
        return self.sql.create_or_replace_view(catalog, schema, view_name, select_sql)

    def create_or_replace_table_from_query(
        self, catalog, schema, table_name, select_sql
    ):
        return self.sql.create_or_replace_table_from_query(
            catalog, schema, table_name, select_sql
        )

    def get_warehouses(self):
        return self.sql.get_warehouses()

    def get_catalogs(self):
        return self.catalog.get_catalogs()

    def get_schemas(self, catalog):
        return self.catalog.get_schemas(catalog)

    def get_ai_gateway_model_services(self):
        """Return AI Gateway model services executable by this principal."""
        from .ModelServiceCatalog import ModelServiceCatalog

        return ModelServiceCatalog(self).list_executable()

    def get_tables(self, catalog, schema):
        return self.catalog.get_tables(catalog, schema)

    def list_tables_and_views(self, catalog, schema):
        return self.catalog.list_tables_and_views(catalog, schema)

    def list_functions(self, catalog, schema):
        return self.catalog.list_functions(catalog, schema)

    def probe_schema_has_tables(self, catalog, schema):
        return self.catalog.probe_schema_has_tables(catalog, schema)

    def check_table_select_permission(self, catalog, schema, table, **kwargs):
        return self.catalog.check_table_select_permission(
            catalog, schema, table, **kwargs
        )

    def get_metric_view_columns_with_roles(self, catalog, schema, name):
        return self.catalog.get_metric_view_columns_with_roles(catalog, schema, name)

    def get_table_columns(self, catalog, schema, table):
        return self.catalog.get_table_columns(catalog, schema, table)

    def get_table_comment(self, catalog, schema, table):
        return self.catalog.get_table_comment(catalog, schema, table)

    def get_volumes(self, catalog, schema):
        return self.catalog.get_volumes(catalog, schema)

    def list_volumes(self, catalog, schema):
        return self.catalog.list_volumes(catalog, schema)

    def create_volume(self, catalog, schema, volume_name):
        return self.catalog.create_volume(catalog, schema, volume_name)

    def get_dashboards(self):
        return self.dashboards.get_dashboards()

    def get_dashboard_parameters(self, dashboard_id):
        return self.dashboards.get_dashboard_parameters(dashboard_id)

    def get_current_user_email(self):
        return self.workspace.get_current_user_email()

    def get_current_user_groups(self, *, raise_on_error: bool = False):
        return self.workspace.get_current_user_groups(raise_on_error=raise_on_error)

    def list_workspace_users(self, max_results=500):
        return self.workspace.list_users(max_results)

    def list_workspace_groups(self):
        return self.workspace.list_groups()

    def search_users(self, query, max_results=50):
        return self.workspace.search_users(query, max_results)

    def search_groups(self, query, max_results=50):
        return self.workspace.search_groups(query, max_results)

    def get_app_permissions(self, app_name):
        return self.workspace.get_app_permissions(app_name)

    def list_app_principals(self, app_name):
        return self.workspace.list_app_principals(app_name)

    def list_secret_scopes(self):
        return self.secrets.list_scopes()

    def list_secret_keys(self, scope):
        return self.secrets.list_keys(scope)

    @property
    def last_app_permissions_status(self) -> int:
        """Expose the HTTP status of the last ``list_app_principals`` call."""
        return self.workspace.last_app_permissions_status

    def get_oauth_token(self):
        """Return an OAuth token from the Databricks auth layer."""
        return self.auth.get_oauth_token()

    def get_auth_headers(self):
        """Return authorization headers for REST API calls."""
        return self.auth.get_auth_headers()

    def get_sql_connection_params(self):
        """Return connection parameters for SQL Warehouse connections."""
        return self.auth.get_sql_connection_params()
