"""GraphQL error masking: validation errors pass through, resolver errors stay masked.

``_graphql_safe_error_message`` must keep raw exception strings (database
errors, stack details) away from clients, but graphql-core's own validation,
syntax and variable errors name the offending field and the closest valid one.
An agent needs them to correct its query.
"""

import json
from types import SimpleNamespace
from typing import List
from unittest.mock import MagicMock

import pytest
import strawberry

import back.fastapi.graphql_routes as gql
from back.core.errors import NotFoundError

pytestmark = pytest.mark.unit

GENERIC = "The query could not be executed."
SECRET = "secret sql: SELECT * FROM prod.private_table"


@strawberry.type
class Brand:
    name: str


@strawberry.type
class Query:
    @strawberry.field
    def brands(self, limit: int = 5) -> List[Brand]:
        return [Brand(name="acme")][:limit]

    @strawberry.field
    def broken(self) -> str:
        raise RuntimeError(SECRET)

    @strawberry.field
    def missing(self) -> str:
        raise NotFoundError("Brand 'x' not found")


SCHEMA = strawberry.Schema(Query)


def _messages(query: str, **kwargs) -> List[str]:
    result = SCHEMA.execute_sync(query, **kwargs)
    assert result.errors, "the query was expected to fail"
    return [gql._graphql_safe_error_message(e) for e in result.errors]


class TestGraphqlSafeErrorMessage:
    def test_unknown_field_message_names_the_closest_valid_field(self):
        (message,) = _messages("{ allBrand(limit: 5) { name } }")

        assert "Cannot query field 'allBrand'" in message
        assert "Did you mean 'brands'" in message

    def test_unknown_subfield_message_passes_through(self):
        (message,) = _messages("{ brands { nme } }")

        assert "Cannot query field 'nme' on type 'Brand'" in message

    def test_syntax_error_message_passes_through(self):
        (message,) = _messages("{ brands { name ")

        assert message.startswith("Syntax Error")

    def test_wrong_argument_type_message_passes_through(self):
        (message,) = _messages('{ brands(limit: "x") { name } }')

        assert "Int cannot represent non-integer value" in message

    def test_missing_variable_message_passes_through(self):
        (message,) = _messages("query($n: Int!) { brands(limit: $n) { name } }")

        assert "Variable '$n'" in message

    def test_resolver_exception_stays_masked(self):
        (message,) = _messages("{ broken }")

        assert message == GENERIC
        assert "secret" not in message

    def test_ontobricks_error_message_is_kept(self):
        (message,) = _messages("{ missing }")

        assert message == "Brand 'x' not found"


class TestGraphqlExecuteErrorResponse:
    async def test_bad_field_returns_400_with_the_validation_message(
        self, monkeypatch
    ):
        monkeypatch.setattr(
            gql,
            "_load_domain_from_registry",
            lambda *a, **k: SimpleNamespace(domain_folder="d"),
        )
        monkeypatch.setattr(gql, "assert_public_graph_read", lambda *a, **k: None)
        monkeypatch.setattr(
            gql,
            "_get_schema_and_context",
            lambda *a, **k: (SCHEMA, {"triplestore": None}),
        )
        req = SimpleNamespace(scope={"path": "/graphql/d"})

        response = await gql.graphql_execute(
            request=req,
            domain_name="d",
            body=gql.GraphQLRequest(query="{ allBrand { name } }"),
            cache=None,
            session_mgr=MagicMock(),
            settings=MagicMock(),
        )

        assert response.status_code == 400
        message = json.loads(response.body)["errors"][0]["message"]
        assert "Did you mean 'brands'" in message
