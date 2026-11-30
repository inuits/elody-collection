import pytest
from werkzeug.exceptions import BadRequest, Forbidden, NotFound

from resources.batch_read import MAX_IDS, read_entities_by_ids, requested_ids


def reader(entities, forbidden=()):
    calls = []

    def read_one(id):
        calls.append(id)
        if id in forbidden:
            raise Forbidden()
        if id not in entities:
            raise NotFound()
        return entities[id]

    return read_one, calls


def test_returns_readable_entities_by_the_requested_id():
    read_one, _ = reader({"A": {"_id": "uuid-a"}, "B": {"_id": "uuid-b"}})

    result = read_entities_by_ids(["B", "A"], read_one)

    assert result == {
        "results": {"B": {"_id": "uuid-b"}, "A": {"_id": "uuid-a"}},
        "forbidden": [],
        "missing": [],
    }


def test_reports_forbidden_and_missing_ids_without_their_documents():
    read_one, _ = reader({"A": {"id": "A"}, "P": {"id": "P"}}, forbidden={"P"})

    result = read_entities_by_ids(["A", "P", "X"], read_one)

    assert result == {
        "results": {"A": {"id": "A"}},
        "forbidden": ["P"],
        "missing": ["X"],
    }


def test_reads_each_id_once():
    read_one, calls = reader({"A": {"id": "A"}})

    result = read_entities_by_ids(["A", "A", "A"], read_one)

    assert calls == ["A"]
    assert result["results"] == {"A": {"id": "A"}}


def test_lets_other_errors_through():
    def read_one(id):
        raise RuntimeError("storage down")

    with pytest.raises(RuntimeError):
        read_entities_by_ids(["A"], read_one)


def test_accepts_a_list_of_ids():
    assert requested_ids({"ids": ["A", "B"]}) == ["A", "B"]


@pytest.mark.parametrize(
    "body",
    [
        None,
        {},
        {"ids": "A"},
        {"ids": [1]},
        {"ids": [""]},
        {"ids": ["A"] * (MAX_IDS + 1)},
    ],
)
def test_rejects_anything_else(body):
    with pytest.raises(BadRequest):
        requested_ids(body)
