from unittest.mock import MagicMock, patch

import pytest
from search import typesense_client

RESULT = {"found": 1, "hits": [{"document": {"_id": "a"}}]}
LONG_FILTER = "id:=[" + ",".join(f"`{i}`" for i in range(2000)) + "]"


@pytest.fixture
def client():
    client = MagicMock()
    client.collections.__getitem__.return_value.documents.search.return_value = RESULT
    client.multi_search.perform.return_value = {"results": [RESULT]}
    with patch.object(typesense_client, "get_typesense_client", return_value=client):
        yield client


@pytest.mark.parametrize(
    "function", [typesense_client.search, typesense_client.search_all_ids]
)
class TestLongFilterSearch:
    def test_long_filter_is_sent_as_post(self, client, function):
        assert function("entities", "*", "", filter_by=LONG_FILTER)["ids"] == ["a"]

        sent = client.multi_search.perform.call_args[0][0]["searches"][0]
        assert sent["collection"] == "entities"
        assert sent["filter_by"] == LONG_FILTER

    def test_short_filter_keeps_using_get(self, client, function):
        function("entities", "*", "", filter_by="type:=a")

        client.multi_search.perform.assert_not_called()

    def test_rejected_post_falls_back(self, client, function):
        client.multi_search.perform.return_value = {"results": [{"error": "bad"}]}

        assert function("entities", "*", "", filter_by=LONG_FILTER) is None
