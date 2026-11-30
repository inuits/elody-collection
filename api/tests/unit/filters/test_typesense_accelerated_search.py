"""
Unit tests for Typesense accelerated search in BaseFilterResource.

Tests pagination, multi-type filters, fallback behavior, and count consistency.
"""

from unittest.mock import MagicMock, patch

import pytest


def make_mongo_doc(doc_id, doc_type="work_word"):
    return {"_id": doc_id, "type": doc_type, "identifiers": []}


def make_ts_result(ids, total_count):
    return {"ids": ids, "count": total_count}


@pytest.fixture
def flask_app():
    from flask import Flask

    app = Flask(__name__)
    app.config["TESTING"] = True
    return app


@pytest.fixture
def mock_filter_engine():
    engine = MagicMock()
    engine.filter.return_value = {
        "results": [],
        "count": 0,
        "skip": 0,
        "limit": 20,
    }
    return engine


@pytest.fixture
def mock_storage():
    storage = MagicMock()
    storage._prepare_mongo_document.side_effect = lambda doc, _: doc
    return storage


def make_mock_config(collection_name):
    config = MagicMock()
    config.crud.return_value = {"collection": collection_name}
    return config


@pytest.fixture
def mock_config_mapper():
    """Mock object configuration mapper with type->collection mapping."""
    type_to_collection = {
        "work_word": "bibliographic_entities_actual",
        "work_music": "bibliographic_entities_actual",
        "work_computer_file": "bibliographic_entities_actual",
        "work_serial": "bibliographic_entities_actual",
        "manifestation_word": "bibliographic_entities_actual",
        "person": "entities_actual",
        "corporation": "entities_actual",
        "subject": "entities_actual",
        "genre": "entities_actual",
    }
    mapper = MagicMock()
    mapper.get.side_effect = lambda t: make_mock_config(
        type_to_collection.get(t, "entities_actual")
    )
    return mapper


@pytest.fixture
def resource(mock_filter_engine, mock_storage, mock_config_mapper):
    with (
        patch("resources.base_filter_resource.FilterManagerV2") as mock_fm,
        patch("resources.base_filter_resource.StorageManager") as mock_sm,
        patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper,
    ):
        mock_fm.return_value.get_filter_engine.return_value = mock_filter_engine

        mock_sm_instance = MagicMock()
        mock_sm_instance.get_db_engine.return_value = mock_storage
        mock_sm.return_value = mock_sm_instance

        mock_mapper.return_value = mock_config_mapper

        from resources.base_filter_resource import BaseFilterResource

        res = BaseFilterResource.__new__(BaseFilterResource)
        res.filter_engine_v2 = mock_filter_engine

        yield res


class TestTypesenseFilterClassification:
    """Test that filters are correctly classified into text, type, and remaining."""

    def test_multiple_type_filters_collected(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {"type": "type", "value": "work_music", "match_exact": True},
                {"type": "type", "value": "person", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result(["id1", "id2"], 2)

                with patch("resources.base_filter_resource.StorageManager") as mock_sm:
                    mock_storage = MagicMock()
                    mock_storage.db.__getitem__.return_value.find.return_value = [
                        make_mongo_doc("id1"),
                        make_mongo_doc("id2"),
                    ]
                    mock_storage._prepare_mongo_document.side_effect = lambda doc, _: (
                        doc
                    )
                    mock_sm.return_value.get_db_engine.return_value = mock_storage

                    resource._execute_typesense_accelerated_search(
                        query,
                        "entities",
                        {
                            "enabled": True,
                            "collection": "entities",
                            "search_fields": ["properties.name.value"],
                        },
                    )

                # Verify Typesense was called with all 3 types
                call_kwargs = mock_ts.call_args
                filter_by = call_kwargs.kwargs.get("filter_by") or call_kwargs[1].get(
                    "filter_by"
                )
                assert "work_word" in filter_by
                assert "work_music" in filter_by
                assert "person" in filter_by

    def test_selection_type_filter_also_collected(self, flask_app, resource):
        """Selection filter with key='type' extracts types for Typesense filter_by.
        Since it's not added to remaining_filters, the normal search path is used."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word", "work_music"],
                    "match_exact": True,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "bach",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result(["id1"], 1)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                call_kwargs = mock_ts.call_args
                filter_by = call_kwargs.kwargs.get("filter_by") or call_kwargs[1].get(
                    "filter_by"
                )
                assert "work_word" in filter_by
                assert "work_music" in filter_by

    def test_selection_with_match_exact_false_treated_as_text(
        self, flask_app, resource
    ):
        """A selection filter with match_exact=false and a string value is a text search."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word"],
                    "match_exact": True,
                },
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.ref_authors.key"],
                    "value": "brusselmans",
                    "match_exact": False,
                },
            ]

            text, types, exact, remaining = resource._classify_filters_for_typesense(
                query
            )
            assert len(text) == 1
            assert text[0]["value"] == "brusselmans"
            assert "work_word" in types
            assert len(remaining) == 0

    def test_selection_with_match_exact_true_is_exact_match(self, flask_app, resource):
        """A selection filter with match_exact=true is an exact-match filter."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.ref_authors.key"],
                    "value": "brusselmans",
                    "match_exact": True,
                },
            ]

            text, types, exact, remaining = resource._classify_filters_for_typesense(
                query
            )
            assert len(text) == 0
            assert len(exact) == 1
            assert len(remaining) == 0

    def test_selection_with_list_value_is_exact_match(self, flask_app, resource):
        """A selection filter with a list value (multi-select) is an exact match."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "properties.ref_genre.value",
                    "value": ["fiction", "thriller"],
                    "match_exact": True,
                },
            ]

            text, types, exact, remaining = resource._classify_filters_for_typesense(
                query
            )
            assert len(text) == 0
            assert len(exact) == 1
            assert len(remaining) == 0

    def test_lookup_filter_resolved_via_typesense(self, flask_app, resource):
        """A filter with a lookup should be resolved via Typesense search on the foreign collection."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word"],
                    "match_exact": True,
                },
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.ref_authors.key"],
                    "value": "brusselmans",
                    "match_exact": False,
                    "lookup": {
                        "from": "entities_actual",
                        "local_field": "properties.ref_authors.value",
                        "foreign_field": "_id",
                        "as": "lookup.virtual_relations.ref_authors",
                    },
                },
            ]

            text, types, exact, remaining = resource._classify_filters_for_typesense(
                query
            )
            # The lookup filter value is a string with match_exact=False,
            # so it is classified as text and resolved into an ID-based filter
            # via Typesense lookup later in the execute path.
            assert "work_word" in types

    def test_lookup_filter_with_match_exact_is_exact_match(self, flask_app, resource):
        """A lookup filter with match_exact=True is classified as exact-match,
        keeping its lookup so the execute path can defer it to MongoDB when the
        key isn't a Typesense search field."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": ["vlacc:1|identifiers"],
                    "value": ["PERS-12345"],
                    "match_exact": True,
                    "lookup": {
                        "from": "entities_actual",
                        "local_field": "properties.ref_authors.value",
                        "foreign_field": "_id",
                        "as": "lookup.virtual_relations.ref_authors",
                    },
                },
            ]

            text, types, exact, remaining = resource._classify_filters_for_typesense(
                query
            )
            assert len(exact) == 1
            assert exact[0].get("lookup") is not None

    def test_single_type_filter_uses_exact_match(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                call_kwargs = mock_ts.call_args
                filter_by = call_kwargs.kwargs.get("filter_by") or call_kwargs[1].get(
                    "filter_by"
                )
                assert filter_by == "type:=work_word"

    def test_wildcard_text_filter_sent_to_typesense(
        self, flask_app, resource, mock_filter_engine
    ):
        """Since commit 38fbea30 wildcard text filters are routed through
        Typesense (q="*" + group_by) rather than excluded, so the '*' term is
        part of the search query alongside any concrete term."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "*",
                    "match_exact": False,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.title.value"],
                    "value": "mars",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": [
                            "properties.name.value",
                            "properties.title.value",
                        ],
                    },
                )

                # Both terms are sent to Typesense as the search query.
                call_args = mock_ts.call_args
                search_query = call_args[0][1]
                assert search_query == "* mars"


class TestMultiKeyExactMatchFilter:
    """A multi-key OR exact-match selection filter must query ALL keys.

    Regression: previously only key[0] survived, so entity types whose data
    lives in a non-first key (e.g. nomen/time/place use properties.title.value)
    returned no results, while person/corporation (properties.name.value)
    worked by accident.
    """

    SUBJECT_KEYS = [
        "vlacc:1|properties.name.value",
        "vlacc:1|properties.title.value",
        "vlacc:1|properties.non_preferred_name.value",
        "vlacc:1|properties.non_preferred_title.value",
    ]
    SEARCH_FIELDS = [
        "properties.name.value",
        "properties.title.value",
        "properties.non_preferred_name.value",
        "properties.non_preferred_title.value",
    ]

    def test_all_keys_present_in_filter_by_or_group(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": self.SUBJECT_KEYS,
                    "value": ["Bladmuziek"],
                    "match_exact": True,
                    "operator": "or",
                },
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["nomen", "person"],
                    "match_exact": True,
                },
            ]
            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result(["id1"], 1)
                with patch("resources.base_filter_resource.StorageManager") as mock_sm:
                    mock_storage = MagicMock()
                    mock_storage.db.__getitem__.return_value.find.return_value = [
                        make_mongo_doc("id1")
                    ]
                    mock_storage._prepare_mongo_document.side_effect = lambda doc, _: (
                        doc
                    )
                    mock_sm.return_value.get_db_engine.return_value = mock_storage

                    resource._execute_typesense_accelerated_search(
                        query,
                        "entities",
                        {
                            "enabled": True,
                            "collection": "entities",
                            "search_fields": self.SEARCH_FIELDS,
                        },
                    )

            filter_by = mock_ts.call_args.kwargs.get("filter_by") or mock_ts.call_args[
                1
            ].get("filter_by")
            assert "properties_name_value:=" in filter_by
            assert "properties_title_value:=" in filter_by
            assert "properties_non_preferred_name_value:=" in filter_by
            assert "properties_non_preferred_title_value:=" in filter_by
            # The keys must be OR-ed together, not AND-ed.
            assert "||" in filter_by

    def test_non_indexed_key_falls_back_to_mongo(self, flask_app, resource):
        """If any key is not indexed in Typesense, push the whole filter to the
        v2 MongoDB engine rather than silently dropping an OR branch."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": [
                        "vlacc:1|properties.name.value",
                        "vlacc:1|properties.not_indexed.value",
                    ],
                    "value": ["Bach"],
                    "match_exact": True,
                    "operator": "or",
                },
            ]
            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )
                # No exact-match Typesense query — resolved via MongoDB v2 engine.
                mock_ts.assert_not_called()
            assert resource.filter_engine_v2.filter.called


class TestMultiKeyTextFilter:
    """A multi-key (OR) text filter must search ALL keys in Typesense.

    Regression: previously only key[0] survived in both the indexed-field gate
    and the query_by builder, so an entity picker searching e.g. code + title
    only ever queried the code field — searching by title returned nothing
    (vlacc language picker on the expression create form).
    """

    LANGUAGE_KEYS = [
        "vlacc:1|properties.code.value",
        "vlacc:1|properties.title.value",
    ]
    SEARCH_FIELDS = ["properties.code.value", "properties.title.value"]

    def test_all_keys_present_in_query_by(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "language", "match_exact": True},
                {
                    "type": "text",
                    "key": self.LANGUAGE_KEYS,
                    "value": "engels",
                    "match_exact": False,
                    "operator": "or",
                },
            ]
            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result(["id1"], 1)
                with patch("resources.base_filter_resource.StorageManager") as mock_sm:
                    mock_storage = MagicMock()
                    mock_storage.db.__getitem__.return_value.find.return_value = [
                        make_mongo_doc("id1")
                    ]
                    mock_storage._prepare_mongo_document.side_effect = lambda doc, _: (
                        doc
                    )
                    mock_sm.return_value.get_db_engine.return_value = mock_storage

                    resource._execute_typesense_accelerated_search(
                        query,
                        "entities",
                        {
                            "enabled": True,
                            "collection": "entities",
                            "search_fields": self.SEARCH_FIELDS,
                        },
                    )

            # query_by is the 3rd positional arg to typesense_search.
            query_by = mock_ts.call_args[0][2]
            assert "properties_code_value" in query_by
            assert "properties_title_value" in query_by

    def test_non_indexed_key_falls_back_to_mongo(self, flask_app, resource):
        """If any key of a multi-key text filter is not indexed, defer the whole
        filter to the MongoDB engine rather than silently dropping an OR branch."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": [
                        "vlacc:1|properties.code.value",
                        "vlacc:1|properties.not_indexed.value",
                    ],
                    "value": "engels",
                    "match_exact": False,
                },
            ]
            with patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo:
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }
                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.code.value"],
                    },
                )
                mock_mongo.assert_called_once_with(query, "entities")


class TestRepeatedTextFilterValues:
    SEARCH_FIELDS = [
        "properties.title.value",
        "properties.non_preferred_title.value",
        "properties.authority_record_number.value",
    ]

    def _search(self, flask_app, resource, filters):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [{"type": "type", "value": "genre", "match_exact": True}] + [
                {
                    "type": "text",
                    "key": [f"vlacc:1|{key}"],
                    "value": value,
                    "match_exact": False,
                    "operator": "or",
                }
                for key, value in filters
            ]
            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)
                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": self.SEARCH_FIELDS,
                    },
                )
            return mock_ts.call_args[0]

    def test_same_value_on_several_keys_is_searched_once(self, flask_app, resource):
        args = self._search(
            flask_app,
            resource,
            [(key, "boekbesprek") for key in self.SEARCH_FIELDS],
        )

        assert args[1] == "boekbesprek"
        assert args[2].split(",") == [
            "properties_title_value",
            "properties_non_preferred_title_value",
            "properties_authority_record_number_value",
        ]

    def test_different_values_are_all_kept_in_order(self, flask_app, resource):
        args = self._search(
            flask_app,
            resource,
            [
                ("properties.title.value", "harry"),
                ("properties.authority_record_number.value", "123"),
            ],
        )

        assert args[1] == "harry 123"

    def test_a_later_repeat_does_not_reorder(self, flask_app, resource):
        args = self._search(
            flask_app,
            resource,
            [
                ("properties.title.value", "a"),
                ("properties.non_preferred_title.value", "b"),
                ("properties.authority_record_number.value", "a"),
            ],
        )

        assert args[1] == "a b"


class TestTypesensePagination:
    """Test pagination behavior with Typesense."""

    def test_page1_returns_correct_count(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
            ]
            ids = [f"id{i}" for i in range(20)]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(ids, 50)

                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc(id) for id in ids
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert result["count"] == 50
            assert len(result["results"]) == 20

    def test_typesense_receives_correct_offset_and_limit(self, flask_app, resource):
        """Typesense should receive offset=skip and per_page=limit."""
        with flask_app.test_request_context(
            "/entities/filter?limit=10&skip=30",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 50)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                call_kwargs = mock_ts.call_args
                assert call_kwargs.kwargs.get("per_page") == 10
                assert call_kwargs.kwargs.get("offset") == 30

    def test_empty_page_beyond_results_keeps_count(self, flask_app, resource):
        """When skip is beyond total results, count should still be total."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=60",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                # Typesense returns 0 hits but found=30 (total matches)
                mock_ts.return_value = make_ts_result([], 30)

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert result["count"] == 30
            assert result["results"] == []
            assert result["skip"] == 60
            assert result["limit"] == 20

    def test_count_consistent_across_pages(self, flask_app, resource):
        """Count should be the same on page 1, 2, and beyond."""
        total = 45

        for skip, num_ids in [(0, 20), (20, 20), (40, 5), (60, 0)]:
            with flask_app.test_request_context(
                f"/entities/filter?limit=20&skip={skip}",
                method="POST",
                content_type="application/json",
            ):
                query = [
                    {
                        "type": "text",
                        "key": ["vlacc:1|properties.name.value"],
                        "value": "test",
                        "match_exact": False,
                    },
                ]
                ids = [f"id{skip + i}" for i in range(num_ids)]

                with (
                    patch("resources.base_filter_resource.typesense_search") as mock_ts,
                    patch("resources.base_filter_resource.StorageManager") as mock_sm,
                ):
                    mock_ts.return_value = make_ts_result(ids, total)

                    mock_storage = MagicMock()
                    mock_storage.db.__getitem__.return_value.find.return_value = [
                        make_mongo_doc(id) for id in ids
                    ]
                    mock_storage._prepare_mongo_document.side_effect = lambda doc, _: (
                        doc
                    )
                    mock_sm.return_value.get_db_engine.return_value = mock_storage

                    result = resource._execute_typesense_accelerated_search(
                        query,
                        "entities",
                        {
                            "enabled": True,
                            "collection": "entities",
                            "search_fields": ["properties.name.value"],
                        },
                    )

                assert result["count"] == total, (
                    f"Count should be {total} at skip={skip}, got {result['count']}"
                )

    def test_next_link_present_when_more_results(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]
            ids = [f"id{i}" for i in range(20)]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(ids, 50)

                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc(id) for id in ids
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert "next" in result
            assert "skip=20" in result["next"]

    def test_no_next_link_on_last_page(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=40",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]
            ids = [f"id{i}" for i in range(5)]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(ids, 45)

                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc(id) for id in ids
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert "next" not in result
            assert "previous" in result


class TestTypesenseFallback:
    """Test fallback to MongoDB when Typesense is unavailable."""

    def test_fallback_when_typesense_returns_none(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = None  # Typesense unavailable

                with patch.object(
                    resource, "_execute_advanced_search_with_query_v2"
                ) as mock_mongo:
                    mock_mongo.return_value = {
                        "results": [],
                        "count": 0,
                        "skip": 0,
                        "limit": 20,
                    }

                    resource._execute_typesense_accelerated_search(
                        query,
                        "entities",
                        {
                            "enabled": True,
                            "collection": "entities",
                            "search_fields": ["properties.name.value"],
                        },
                    )

                    mock_mongo.assert_called_once_with(query, "entities")

    def test_falls_back_when_not_enabled(self, flask_app, resource):
        """When typesense_config has enabled=False, fall back to MongoDB."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo:
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": False,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                mock_mongo.assert_called_once_with(query, "entities")

    def test_falls_back_when_no_text_filters(self, flask_app, resource):
        """When query has no text filters, fall back to MongoDB."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {
                    "type": "selection",
                    "key": "status",
                    "value": ["active"],
                    "match_exact": True,
                },
            ]

            with patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo:
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                mock_mongo.assert_called_once_with(query, "entities")


class TestTypesenseResultOrdering:
    """Test that MongoDB results preserve Typesense relevance order."""

    def test_results_ordered_by_typesense_relevance(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]
            # Typesense returns IDs in relevance order
            ts_ids = ["best_match", "good_match", "ok_match"]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(ts_ids, 3)

                # MongoDB returns in different order
                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc("ok_match"),
                    make_mongo_doc("best_match"),
                    make_mongo_doc("good_match"),
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            result_ids = [r["_id"] for r in result["results"]]
            assert result_ids == [
                "best_match",
                "good_match",
                "ok_match",
            ], "Results should be in Typesense relevance order"


class TestTypesenseRemainingFilters:
    """Test behavior when query has filters beyond text and type."""

    def test_remaining_filters_use_search_all_ids(self, flask_app, resource):
        """When remaining filters exist, all IDs should be fetched from Typesense."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
                {
                    "type": "selection",
                    "key": "status",
                    "value": ["active"],
                    "match_exact": True,
                },
            ]

            with (
                patch(
                    "resources.base_filter_resource.typesense_search_all_ids"
                ) as mock_ts_all,
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
            ):
                mock_ts_all.return_value = make_ts_result(["id1", "id2", "id3"], 3)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # search_all_ids should be called, not search
                mock_ts_all.assert_called_once()
                mock_ts.assert_not_called()

    def test_remaining_filters_passed_to_mongodb(
        self, flask_app, resource, mock_filter_engine
    ):
        """Remaining filters + Typesense IDs should be passed to filter engine."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
                {
                    "type": "selection",
                    "key": "status",
                    "value": ["active"],
                    "match_exact": True,
                },
            ]

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id2", "id3"], 3)
                mock_filter_engine.filter.return_value = {
                    "results": [make_mongo_doc("id1")],
                    "count": 1,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # filter_engine should receive remaining filters + ID filter
                call_args = mock_filter_engine.filter.call_args[0]
                filters = call_args[0]
                id_filter = next(
                    (
                        f
                        for f in filters
                        if f.get("key") == "_id" and f.get("type") == "selection"
                    ),
                    None,
                )
                assert id_filter is not None
                assert id_filter["value"] == ["id1", "id2", "id3"]

    @pytest.mark.parametrize(
        "type_filter",
        [
            {"type": "type", "value": "comment"},
            {"type": "selection", "key": "type", "value": ["comment"]},
        ],
    )
    def test_remaining_filters_keep_type_filter_for_sorting(
        self, flask_app, resource, mock_filter_engine, type_filter
    ):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0"
            "&order_by=properties.last_activity_at.value&asc=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                type_filter,
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.status.value"],
                    "value": ["open", "resolved"],
                    "match_exact": True,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.participants.value"],
                    "value": "U-1",
                },
            ]

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id2"], 2)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.status.value"],
                        "sort_fields": ["properties.last_activity_at.value"],
                    },
                )

                filters, _, _, _, order_by, asc = mock_filter_engine.filter.call_args[0]
                assert type_filter in filters
                assert order_by == "properties.last_activity_at.value"
                assert asc is False


class TestTypesenseCrossCollectionFiltering:
    """Test that types from other MongoDB collections are excluded from Typesense query."""

    def test_cross_collection_types_all_sent_to_typesense(self, flask_app, resource):
        """All types are sent to Typesense and all relevant MongoDB collections are queried."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            # Query has work_word (bibliographic_entities_actual) and person (entities_actual)
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {"type": "type", "value": "person", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
            ]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(["id1", "id2"], 2)

                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc("id1", "work_word"),
                    make_mongo_doc("id2", "person"),
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # Typesense should receive both work_word and person
                call_kwargs = mock_ts.call_args
                filter_by = call_kwargs.kwargs.get("filter_by") or call_kwargs[1].get(
                    "filter_by"
                )
                assert "work_word" in filter_by
                assert "person" in filter_by

                # MongoDB should be queried for both collections
                db_calls = mock_storage.db.__getitem__.call_args_list
                queried_collections = {call[0][0] for call in db_calls}
                assert "bibliographic_entities_actual" in queried_collections
                assert "entities_actual" in queried_collections

    def test_all_types_same_collection_kept(self, flask_app, resource):
        """When all types map to the same collection, all are included."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {"type": "type", "value": "work_music", "match_exact": True},
                {"type": "type", "value": "work_serial", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)

                resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                call_kwargs = mock_ts.call_args
                filter_by = call_kwargs.kwargs.get("filter_by") or call_kwargs[1].get(
                    "filter_by"
                )
                assert "work_word" in filter_by
                assert "work_music" in filter_by
                assert "work_serial" in filter_by

    def test_cross_collection_count_includes_all_types(self, flask_app, resource):
        """Count should reflect all matching types across collections."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {"type": "type", "value": "person", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
            ]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                # Typesense returns 20 (both work_word and person matches)
                ids = [f"id{i}" for i in range(20)]
                mock_ts.return_value = make_ts_result(ids, 25)

                mock_storage = MagicMock()
                # Each collection returns its subset; use side_effect
                # to return docs only on first call, empty on second
                all_docs = [make_mongo_doc(f"id{i}") for i in range(20)]
                mock_storage.db.__getitem__.return_value.find.side_effect = [
                    all_docs,
                    [],
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            # Count includes all types (work_word + person)
            assert result["count"] == 25
            assert len(result["results"]) == 20

    def test_cross_collection_types_with_remaining_filters_query_every_collection(
        self, flask_app, resource, mock_filter_engine
    ):
        """A permission filter must not confine a mixed-type search to the first type's collection."""
        with flask_app.test_request_context(
            "/entities/filter?limit=2&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word", "person"],
                    "match_exact": True,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
                {
                    "type": "selection",
                    "key": "status",
                    "value": ["active"],
                    "match_exact": True,
                },
            ]
            docs_per_collection = {
                "bibliographic_entities_actual": [make_mongo_doc("id3")],
                "entities_actual": [
                    make_mongo_doc("id1", "person"),
                    make_mongo_doc("id2", "person"),
                ],
            }
            mock_filter_engine.filter.side_effect = (
                lambda _query, _skip, _limit, collection, *_args, **_kwargs: {
                    "results": docs_per_collection[collection],
                    "count": len(docs_per_collection[collection]),
                }
            )

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id3", "id2"], 3)
                result = resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            queried = {call[0][3] for call in mock_filter_engine.filter.call_args_list}
            assert queried == {"bibliographic_entities_actual", "entities_actual"}
            assert [doc["_id"] for doc in result["results"]] == ["id1", "id3"]
            assert result["count"] == 3

    @pytest.mark.parametrize(
        "skip, expected_ids",
        [(0, ["id1", "id3", "id2"]), (1, ["id3", "id2"])],
    )
    def test_cross_collection_types_with_remaining_filters_and_no_limit_return_every_result(
        self, flask_app, resource, mock_filter_engine, skip, expected_ids
    ):
        with flask_app.test_request_context(
            f"/entities/filter?limit=-1&skip={skip}",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word", "person"],
                    "match_exact": True,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mars",
                    "match_exact": False,
                },
                {
                    "type": "selection",
                    "key": "status",
                    "value": ["active"],
                    "match_exact": True,
                },
            ]
            docs_per_collection = {
                "bibliographic_entities_actual": [make_mongo_doc("id3")],
                "entities_actual": [
                    make_mongo_doc("id1", "person"),
                    make_mongo_doc("id2", "person"),
                ],
            }
            mock_filter_engine.filter.side_effect = (
                lambda _query, _skip, _limit, collection, *_args, **_kwargs: {
                    "results": docs_per_collection[collection],
                    "count": len(docs_per_collection[collection]),
                }
            )

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id3", "id2"], 3)
                result = resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert [doc["_id"] for doc in result["results"]] == expected_ids
            assert result["count"] == 3

    def test_page2_with_cross_collection_types(self, flask_app, resource):
        """Page 2 should return results even when cross-collection types are in the query."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=20",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {"type": "type", "value": "work_word", "match_exact": True},
                {"type": "type", "value": "person", "match_exact": True},
                {"type": "type", "value": "corporation", "match_exact": True},
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                # 5 results on page 2 (offset=20), 45 total matches
                page2_ids = [f"id{20 + i}" for i in range(5)]
                mock_ts.return_value = make_ts_result(page2_ids, 45)

                mock_storage = MagicMock()
                # Return docs only from first collection, empty from second
                all_docs = [make_mongo_doc(id) for id in page2_ids]
                mock_storage.db.__getitem__.return_value.find.side_effect = [
                    all_docs,
                    [],
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                result = resource._execute_typesense_accelerated_search(
                    query,
                    "bibliographic_entities_actual",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

            assert result["count"] == 45
            assert len(result["results"]) == 5
            assert result["skip"] == 20


class TestSmartFilterClassification:
    """Test that text filters on non-indexed fields are moved to remaining_filters."""

    def test_non_indexed_field_moves_to_remaining(
        self, flask_app, resource, mock_filter_engine
    ):
        """Text filter on a field not in search_fields should become a remaining_filter."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.isbn.value"],
                    "value": "978-123",
                    "match_exact": False,
                },
            ]

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id2"], 2)
                mock_filter_engine.filter.return_value = {
                    "results": [make_mongo_doc("id1")],
                    "count": 1,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # Typesense should only get "mozart" (name is indexed)
                call_args = mock_ts_all.call_args
                search_query = call_args[0][1]
                assert search_query == "mozart"
                assert "978-123" not in search_query

                # isbn filter should be passed to MongoDB as remaining
                mongo_call = mock_filter_engine.filter.call_args[0]
                mongo_filters = mongo_call[0]
                isbn_filter = next(
                    (
                        f
                        for f in mongo_filters
                        if f.get("key") == ["vlacc:1|properties.isbn.value"]
                    ),
                    None,
                )
                assert isbn_filter is not None

    def test_all_non_indexed_falls_back_to_mongodb(self, flask_app, resource):
        """When ALL text filters are on non-indexed fields, fall back entirely to MongoDB."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.isbn.value"],
                    "value": "978-123",
                    "match_exact": False,
                },
            ]

            with patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo:
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # Should fall back to MongoDB with the full original query
                mock_mongo.assert_called_once_with(query, "entities")

    def test_indexed_field_stays_in_typesense(self, flask_app, resource):
        """Text filter on a field in search_fields should be sent to Typesense."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # Typesense search should be called (not search_all_ids)
                mock_ts.assert_called_once()
                search_query = mock_ts.call_args[0][1]
                assert search_query == "test"

    def test_string_key_format_checked_against_search_fields(self, flask_app, resource):
        """Text filter with a plain string key should be checked against search_fields."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": "properties.name.value",
                    "value": "test",
                    "match_exact": False,
                },
            ]

            with patch("resources.base_filter_resource.typesense_search") as mock_ts:
                mock_ts.return_value = make_ts_result([], 0)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                mock_ts.assert_called_once()

    def test_or_operator_non_indexed_logs_warning(self, flask_app, resource):
        """Text filter with operator 'or' on a non-indexed field should log a warning."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.isbn.value"],
                    "value": "978-123",
                    "match_exact": False,
                    "operator": "or",
                },
            ]

            with (
                patch.object(
                    resource, "_execute_advanced_search_with_query_v2"
                ) as mock_mongo,
                patch("resources.base_filter_resource.log") as mock_log,
            ):
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                mock_log.warning.assert_called_once()
                warning_msg = mock_log.warning.call_args[0][0]
                assert "properties.isbn.value" in warning_msg
                assert "or" in warning_msg.lower()

    def test_mixed_indexed_and_non_indexed_uses_search_all_ids(
        self, flask_app, resource, mock_filter_engine
    ):
        """When some text filters are indexed and others aren't, use search_all_ids
        because non-indexed filters become remaining_filters."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.publisher.value"],
                    "value": "oxford",
                    "match_exact": False,
                },
            ]

            with (
                patch(
                    "resources.base_filter_resource.typesense_search_all_ids"
                ) as mock_ts_all,
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
            ):
                mock_ts_all.return_value = make_ts_result(["id1"], 1)
                mock_filter_engine.filter.return_value = {
                    "results": [make_mongo_doc("id1")],
                    "count": 1,
                    "skip": 0,
                    "limit": 20,
                }

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.name.value"],
                    },
                )

                # search_all_ids used because publisher is a remaining_filter
                mock_ts_all.assert_called_once()
                mock_ts.assert_not_called()

    def test_all_fields_indexed_no_remaining(self, flask_app, resource):
        """When all text filter fields are in search_fields, no remaining_filters
        are created from text filters — regular typesense_search is used."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                },
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.isbn.value"],
                    "value": "978-123",
                    "match_exact": False,
                },
            ]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.StorageManager") as mock_sm,
            ):
                mock_ts.return_value = make_ts_result(["id1"], 1)

                mock_storage = MagicMock()
                mock_storage.db.__getitem__.return_value.find.return_value = [
                    make_mongo_doc("id1")
                ]
                mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
                mock_sm.return_value.get_db_engine.return_value = mock_storage

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": [
                            "properties.name.value",
                            "properties.isbn.value",
                        ],
                    },
                )

                # Regular search used (not search_all_ids)
                mock_ts.assert_called_once()
                search_query = mock_ts.call_args[0][1]
                assert "mozart" in search_query
                assert "978-123" in search_query


class TestClassifyFiltersForTypesense:
    """Unit tests for _classify_filters_for_typesense helper."""

    def test_text_filter_classified(self, resource):
        query = [{"type": "text", "value": "mars", "match_exact": False}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert len(text) == 1
        assert text[0]["value"] == "mars"
        assert types == []
        assert exact == []
        assert remaining == []

    def test_exact_text_filter_goes_to_remaining(self, resource):
        query = [{"type": "text", "value": "mars", "match_exact": True}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == []
        assert exact == []
        assert len(remaining) == 1

    def test_wildcard_text_classified_as_text(self, resource):
        # Since commit 38fbea30 the `value != "*"` exclusion was dropped:
        # wildcard text filters are routed through Typesense (q="*" + group_by).
        query = [{"type": "text", "value": "*", "match_exact": False}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert len(text) == 1
        assert types == []
        assert exact == []
        assert remaining == []

    def test_empty_value_text_goes_to_remaining(self, resource):
        query = [{"type": "text", "value": "", "match_exact": False}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == []
        assert exact == []
        assert len(remaining) == 1

    def test_none_value_text_goes_to_remaining(self, resource):
        query = [{"type": "text", "value": None, "match_exact": False}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == []
        assert exact == []
        assert len(remaining) == 1

    def test_type_filter_single_value(self, resource):
        query = [{"type": "type", "value": "work_word"}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == ["work_word"]
        assert remaining == []

    def test_type_filter_list_value(self, resource):
        query = [{"type": "type", "value": ["a", "b"]}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == ["a", "b"]
        assert remaining == []

    def test_selection_type_filter_extracted(self, resource):
        query = [{"type": "selection", "key": "type", "value": ["a", "b"]}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == ["a", "b"]
        assert remaining == []

    def test_exact_match_selection_classified_as_exact(self, resource):
        # Since commit 47db92da a match_exact selection with a concrete value
        # is an exact-match filter (resolved natively by Typesense).
        query = [
            {
                "type": "selection",
                "key": "properties.name.value",
                "value": ["Bach"],
                "match_exact": True,
            }
        ]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == []
        assert len(exact) == 1
        assert remaining == []

    def test_non_type_selection_goes_to_remaining(self, resource):
        query = [{"type": "selection", "key": "status", "value": ["active"]}]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert text == []
        assert types == []
        assert exact == []
        assert len(remaining) == 1

    def test_mixed_filters(self, resource):
        query = [
            {"type": "text", "value": "mars", "match_exact": False},
            {"type": "type", "value": "work_word"},
            {"type": "selection", "key": "type", "value": ["person"]},
            {"type": "selection", "key": "status", "value": ["active"]},
        ]
        text, types, exact, remaining = resource._classify_filters_for_typesense(query)
        assert len(text) == 1
        assert types == ["work_word", "person"]
        assert len(remaining) == 1
        assert remaining[0]["key"] == "status"


class TestResolveMongoCollections:
    """Unit tests for _resolve_mongo_collections helper."""

    def test_empty_types_returns_default(self, resource):
        with patch("resources.base_filter_resource.get_object_configuration_mapper"):
            result = resource._resolve_mongo_collections([], "entities")
        assert result == {"entities"}

    def test_single_type_maps_correctly(self, resource):
        with patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper:
            mock_config = MagicMock()
            mock_config.crud.return_value = {
                "collection": "bibliographic_entities_actual"
            }
            mock_mapper.return_value.get.return_value = mock_config

            result = resource._resolve_mongo_collections(["work_word"], "entities")
        assert result == {"bibliographic_entities_actual"}

    def test_multiple_types_multiple_collections(self, resource):
        with patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper:
            type_map = {
                "work_word": "bibliographic_entities_actual",
                "person": "entities_actual",
            }

            def mock_get(t):
                config = MagicMock()
                config.crud.return_value = {"collection": type_map[t]}
                return config

            mock_mapper.return_value.get.side_effect = mock_get

            result = resource._resolve_mongo_collections(
                ["work_word", "person"], "entities"
            )
        assert result == {"bibliographic_entities_actual", "entities_actual"}

    def test_unknown_type_falls_back_to_default(self, resource):
        with patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper:
            mock_mapper.return_value.get.side_effect = Exception("Unknown type")

            result = resource._resolve_mongo_collections(["unknown_type"], "entities")
        assert result == {"entities"}

    def test_unregistered_type_falls_back_to_default(self, resource):
        """An unregistered type resolves to NoneConfiguration, whose crud() has no
        "collection" key. That returns None instead of raising, so the collection
        name must still fall back to the default."""
        with patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper:
            none_config = MagicMock()
            none_config.crud.return_value = {"storage_type": "db"}
            mock_mapper.return_value.get.return_value = none_config

            result = resource._resolve_mongo_collections(
                ["zizoDomein"], "entities_actual"
            )
        assert result == {"entities_actual"}

    def test_mixed_known_and_unregistered_types_never_yield_none(self, resource):
        """A frontend-only subtype alongside a real type must not put None in the
        set: pymongo rejects it with "name must be an instance of str"."""
        with patch(
            "resources.base_filter_resource.get_object_configuration_mapper"
        ) as mock_mapper:

            def mock_get(t):
                config = MagicMock()
                config.crud.return_value = (
                    {"collection": "entities_actual"}
                    if t == "zizo"
                    else {"storage_type": "db"}
                )
                return config

            mock_mapper.return_value.get.side_effect = mock_get

            result = resource._resolve_mongo_collections(
                ["zizo", "zizoDomein", "zizoKast"], "entities_actual"
            )
        assert None not in result
        assert result == {"entities_actual"}


class TestFetchDocumentsFromMongo:
    """Unit tests for _fetch_documents_from_mongo helper."""

    def test_preserves_typesense_relevance_order(self, resource):
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_storage = MagicMock()
            mock_storage.db.__getitem__.return_value.find.return_value = [
                make_mongo_doc("a"),
                make_mongo_doc("b"),
                make_mongo_doc("c"),
            ]
            mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
            mock_sm.return_value.get_db_engine.return_value = mock_storage

            results = resource._fetch_documents_from_mongo(
                ["c", "a", "b"], {"entities"}
            )

        assert [r["_id"] for r in results] == ["c", "a", "b"]

    def test_skips_collections_without_a_name(self, resource):
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_storage = MagicMock()
            mock_col = MagicMock()
            mock_col.find.return_value = []
            mock_storage.db.__getitem__.return_value = mock_col
            mock_sm.return_value.get_db_engine.return_value = mock_storage

            resource._fetch_documents_from_mongo(["id1"], {"entities_actual", None})

        db_calls = mock_storage.db.__getitem__.call_args_list
        queried = {call[0][0] for call in db_calls}
        assert queried == {"entities_actual"}

    def test_fetches_from_multiple_collections(self, resource):
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_storage = MagicMock()
            mock_col = MagicMock()
            mock_col.find.return_value = []
            mock_storage.db.__getitem__.return_value = mock_col
            mock_sm.return_value.get_db_engine.return_value = mock_storage

            resource._fetch_documents_from_mongo(["id1"], {"col1", "col2"})

        db_calls = mock_storage.db.__getitem__.call_args_list
        queried = {call[0][0] for call in db_calls}
        assert "col1" in queried
        assert "col2" in queried

    def test_unknown_docs_sorted_to_end(self, resource):
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_storage = MagicMock()
            mock_storage.db.__getitem__.return_value.find.return_value = [
                make_mongo_doc("a"),
                make_mongo_doc("b"),
                make_mongo_doc("unknown"),
            ]
            mock_storage._prepare_mongo_document.side_effect = lambda doc, _: doc
            mock_sm.return_value.get_db_engine.return_value = mock_storage

            results = resource._fetch_documents_from_mongo(["a", "b"], {"entities"})

        result_ids = [r["_id"] for r in results]
        assert result_ids == ["a", "b", "unknown"]


class TestAddPaginationLinks:
    """Unit tests for _add_pagination_links helper."""

    def test_next_link_when_more_results(self, resource):
        items = {"results": [], "count": 50}
        result = resource._add_pagination_links(items, 0, 20, "other_col")
        assert "next" in result
        assert "skip=20" in result["next"]

    def test_no_next_on_last_page(self, resource):
        items = {"results": [], "count": 45}
        result = resource._add_pagination_links(items, 40, 20, "other_col")
        assert "next" not in result

    def test_previous_link_when_skip_positive(self, resource):
        items = {"results": [], "count": 50}
        result = resource._add_pagination_links(items, 20, 20, "other_col")
        assert "previous" in result
        assert "skip=0" in result["previous"]

    def test_no_previous_on_first_page(self, resource):
        items = {"results": [], "count": 50}
        result = resource._add_pagination_links(items, 0, 20, "other_col")
        assert "previous" not in result

    def test_api_urls_injected_for_entity_collections(self, resource):
        items = {"results": [make_mongo_doc("id1")], "count": 1}
        with patch.object(
            resource, "_inject_api_urls_into_entities", return_value=[]
        ) as mock_inject:
            resource._add_pagination_links(items, 0, 20, "entities")
            mock_inject.assert_called_once()


class TestTypesenseAcceleratedSearchWithFacets:
    """Test that facets from Typesense are passed through in the response."""

    def test_facets_included_in_direct_typesense_response(
        self, flask_app, resource, mock_storage
    ):
        """When Typesense returns facets (no remaining_filters), they appear in the response."""
        query = [{"type": "text", "key": "properties.name.value", "value": "alice"}]
        ts_config = {
            "enabled": True,
            "collection": "entities",
            "search_fields": ["properties.name.value"],
            "facet_fields": ["type"],
        }
        ts_facets = [{"type": [{"_id": "work_word", "count": 5}]}]
        ts_result = {"ids": ["a"], "count": 1, "facets": ts_facets}

        with flask_app.test_request_context("/?skip=0&limit=20"):
            with (
                patch.object(
                    resource,
                    "_classify_filters_for_typesense",
                    return_value=([query[0]], [], [], []),
                ),
                patch.object(
                    resource,
                    "_build_typesense_query",
                    return_value=(
                        "entities",
                        "properties_name_value",
                        "alice",
                        None,
                        None,
                        [],
                        {},
                    ),
                ),
                patch.object(
                    resource,
                    "_execute_typesense_search",
                    return_value=ts_result,
                ),
                patch.object(
                    resource,
                    "_fetch_documents_from_mongo",
                    return_value=[make_mongo_doc("a")],
                ),
                patch.object(
                    resource,
                    "_resolve_mongo_collections",
                    return_value=["entities_actual"],
                ),
                patch.object(
                    resource,
                    "_add_cors_headers",
                ),
                patch.object(
                    resource,
                    "_inject_api_urls_into_entities",
                    side_effect=lambda x: x,
                ),
            ):
                result = resource._execute_typesense_accelerated_search(
                    query, "entities", ts_config
                )

        assert result.get("facets") == ts_facets

    def test_facet_fields_converted_to_facet_by_string(
        self, flask_app, resource, mock_storage
    ):
        """facet_fields from config are converted to Typesense facet_by format."""
        query = [{"type": "text", "key": "properties.name.value", "value": "test"}]
        ts_config = {
            "enabled": True,
            "collection": "entities",
            "search_fields": ["properties.name.value"],
            "facet_fields": ["type", "properties.ref_genre.value"],
        }

        with flask_app.test_request_context("/?skip=0&limit=20"):
            with (
                patch.object(
                    resource,
                    "_classify_filters_for_typesense",
                    return_value=([query[0]], [], [], []),
                ),
                patch.object(
                    resource,
                    "_build_typesense_query",
                    return_value=(
                        "entities",
                        "properties_name_value",
                        "test",
                        None,
                        None,
                        [],
                        {},
                    ),
                ),
                patch.object(
                    resource,
                    "_execute_typesense_search",
                    return_value={"ids": [], "count": 0, "facets": []},
                ) as mock_ts_search,
                patch.object(
                    resource,
                    "_add_cors_headers",
                ),
            ):
                resource._execute_typesense_accelerated_search(
                    query, "entities", ts_config
                )

        call_args = mock_ts_search.call_args
        assert call_args is not None
        # facet_by should be the 8th positional arg or keyword arg
        if len(call_args[0]) > 7:
            assert call_args[0][7] == "type,properties_ref_genre_value"
        else:
            assert call_args[1].get("facet_by") == "type,properties_ref_genre_value"

    def test_no_facets_when_config_has_no_facet_fields(
        self, flask_app, resource, mock_storage
    ):
        """When facet_fields is absent from config, no facets are requested."""
        query = [{"type": "text", "key": "properties.name.value", "value": "test"}]
        ts_config = {
            "enabled": True,
            "collection": "entities",
            "search_fields": ["properties.name.value"],
        }
        ts_result = {"ids": ["a"], "count": 1}

        with flask_app.test_request_context("/?skip=0&limit=20"):
            with (
                patch.object(
                    resource,
                    "_classify_filters_for_typesense",
                    return_value=([query[0]], [], [], []),
                ),
                patch.object(
                    resource,
                    "_build_typesense_query",
                    return_value=(
                        "entities",
                        "properties_name_value",
                        "test",
                        None,
                        None,
                        [],
                        {},
                    ),
                ),
                patch.object(
                    resource,
                    "_execute_typesense_search",
                    return_value=ts_result,
                ),
                patch.object(
                    resource,
                    "_fetch_documents_from_mongo",
                    return_value=[make_mongo_doc("a")],
                ),
                patch.object(
                    resource,
                    "_resolve_mongo_collections",
                    return_value=["entities_actual"],
                ),
                patch.object(
                    resource,
                    "_add_cors_headers",
                ),
                patch.object(
                    resource,
                    "_inject_api_urls_into_entities",
                    side_effect=lambda x: x,
                ),
            ):
                result = resource._execute_typesense_accelerated_search(
                    query, "entities", ts_config
                )

        assert "facets" not in result or result.get("facets") is None

    def test_lookup_resolved_via_typesense_then_used_as_id_filter(
        self, flask_app, resource, mock_storage, mock_filter_engine, mock_config_mapper
    ):
        """A lookup filter should resolve IDs via Typesense, then pass resolved
        ID-based filter to the standard filter pipeline on the correct collection."""
        query = [
            {
                "type": "selection",
                "key": "type",
                "value": ["work_word"],
                "match_exact": True,
            },
            {
                "type": "selection",
                "key": ["vlacc:1|properties.ref_authors.key"],
                "value": "brusselmans",
                "match_exact": False,
                "lookup": {
                    "from": "entities_actual",
                    "local_field": "properties.ref_authors.value",
                    "foreign_field": "_id",
                    "as": "lookup.virtual_relations.ref_authors",
                },
            },
        ]
        ts_config = {
            "enabled": True,
            "collection": "entities",
            "search_fields": ["properties.name.value"],
        }

        with flask_app.test_request_context("/?skip=0&limit=20"):
            mock_mongo_storage = MagicMock()
            mock_mongo_storage.db.__getitem__.return_value.find.return_value = [
                {"_id": "uuid-1", "identifiers": ["uuid-1", "PERS-123"]},
                {"_id": "uuid-2", "identifiers": ["uuid-2", "PERS-456"]},
            ]

            with (
                patch(
                    "resources.base_filter_resource.typesense_search_all_ids"
                ) as mock_ts_all,
                patch(
                    "resources.base_filter_resource.StorageManager"
                ) as mock_sm_lookup,
                patch.object(
                    resource,
                    "_execute_advanced_search_with_query_v2",
                    return_value={"results": [make_mongo_doc("work-1")], "count": 1},
                ) as mock_v2,
                patch.object(
                    resource,
                    "_add_cors_headers",
                ),
            ):
                mock_sm_lookup.return_value.get_db_engine.return_value = (
                    mock_mongo_storage
                )
                mock_ts_all.return_value = {"ids": ["uuid-1", "uuid-2"], "count": 2}

                resource._execute_typesense_accelerated_search(
                    query, "entities", ts_config
                )

                # Verify Typesense was called to resolve the lookup
                assert mock_ts_all.called
                assert "brusselmans" in mock_ts_all.call_args[0][1]

                # Verify the standard filter pipeline was called with resolved filters
                assert mock_v2.called
                resolved_query = mock_v2.call_args[0][0]
                target_collection = mock_v2.call_args[0][1]

                # Should target the correct MongoDB collection, not "entities"
                assert target_collection == "bibliographic_entities_actual"

                # Should contain the resolved ID filter
                id_filter = next(
                    (
                        f
                        for f in resolved_query
                        if f.get("key") == "properties.ref_authors.value"
                    ),
                    None,
                )
                assert id_filter is not None
                assert set(id_filter["value"]) == {
                    "uuid-1",
                    "PERS-123",
                    "uuid-2",
                    "PERS-456",
                }
                assert id_filter["match_exact"] is True

                # Should still contain the type filter
                type_filter = next(
                    (f for f in resolved_query if f.get("key") == "type"),
                    None,
                )
                assert type_filter is not None

    def test_fallback_to_mongodb_preserves_facets(
        self, flask_app, resource, mock_filter_engine
    ):
        """When Typesense is unavailable, MongoDB fallback still returns facets."""
        query = [{"type": "text", "key": "properties.name.value", "value": "test"}]
        ts_config = {
            "enabled": True,
            "collection": "entities",
            "search_fields": ["properties.name.value"],
            "facet_fields": ["type"],
        }
        mongo_facets = [{"type": [{"_id": "person", "count": 10}]}]
        mock_filter_engine.filter.return_value = {
            "results": [],
            "count": 0,
            "skip": 0,
            "limit": 20,
            "facets": mongo_facets,
        }

        with flask_app.test_request_context("/?skip=0&limit=20"):
            with (
                patch.object(
                    resource,
                    "_classify_filters_for_typesense",
                    return_value=([query[0]], [], [], []),
                ),
                patch.object(
                    resource,
                    "_build_typesense_query",
                    return_value=(
                        "entities",
                        "properties_name_value",
                        "test",
                        None,
                        None,
                        [],
                        {},
                    ),
                ),
                patch.object(
                    resource,
                    "_execute_typesense_search",
                    return_value=None,
                ),
                patch.object(
                    resource,
                    "_add_cors_headers",
                ),
                patch.object(
                    resource,
                    "_inject_api_urls_into_entities",
                    side_effect=lambda x: x,
                ),
            ):
                result = resource._execute_typesense_accelerated_search(
                    query, "entities", ts_config
                )

        assert result.get("facets") == mongo_facets


class TestSourceRelationLookupResolution:
    """_resolve_source_relation_lookups rewrites a marked relation lookup into an
    indexed selection on the source entity's own relation values (no $lookup)."""

    def _make_resource(self):
        from resources.base_filter_resource import BaseFilterResource

        return BaseFilterResource.__new__(BaseFilterResource)

    def _forward_lookup_filter(self, value="W-CUR"):
        return {
            "type": "selection",
            "key": ["vlacc:1|lookup.virtual_relations.ref_related_works.identifiers"],
            "operator": "or",
            "value": value,
            "match_exact": True,
            "lookup": {
                "from": "bibliographic_entities_actual",
                "local_field": "id",
                "foreign_field": "properties.ref_related_works.value",
                "as": "lookup.virtual_relations.ref_related_works",
                "resolve_to_source_ids": True,
            },
        }

    def test_marked_lookup_rewritten_to_indexed_id_selection(self):
        mock_storage = MagicMock()
        mock_storage.db.__getitem__.return_value.find.return_value = [
            {"properties": {"ref_related_works": {"value": ["W-A", "W-B", "W-A"]}}}
        ]
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_sm.return_value.get_db_engine.return_value = mock_storage
            resource = self._make_resource()
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word"],
                    "match_exact": True,
                },
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.ref_related_works.value"],
                    "operator": "or",
                    "value": "W-CUR",
                    "match_exact": True,
                },
                self._forward_lookup_filter(),
            ]

            new_query, did_resolve = resource._resolve_source_relation_lookups(query)

        assert did_resolve is True
        forward = next(f for f in new_query if f.get("key") == ["vlacc:1|id"])
        assert forward["type"] == "selection"
        assert forward["key"] == ["vlacc:1|id"]  # schema prefix preserved
        assert forward["value"] == ["W-A", "W-B"]  # deduped, order preserved
        assert forward["match_exact"] is True
        assert forward["operator"] == "or"
        assert "lookup" not in forward
        # the redundant type filter is dropped on resolve; the reverse sibling stays
        assert all(f.get("key") != "type" for f in new_query)
        assert any(
            f.get("key") == ["vlacc:1|properties.ref_related_works.value"]
            for f in new_query
        )

    def test_type_filter_dropped_only_when_resolved(self):
        resource = self._make_resource()
        # no marked lookup -> nothing resolved -> type filter preserved
        query = [
            {
                "type": "selection",
                "key": "type",
                "value": ["work_word"],
                "match_exact": True,
            },
            {
                "type": "selection",
                "key": ["vlacc:1|properties.ref_related_works.value"],
                "value": "W-CUR",
            },
        ]
        new_query, did_resolve = resource._resolve_source_relation_lookups(query)
        assert did_resolve is False
        assert any(f.get("key") == "type" for f in new_query)

    def test_source_entity_looked_up_by_id_or_identifiers(self):
        mock_storage = MagicMock()
        find = mock_storage.db.__getitem__.return_value.find
        find.return_value = []
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_sm.return_value.get_db_engine.return_value = mock_storage
            resource = self._make_resource()
            resource._resolve_source_relation_lookups(
                [self._forward_lookup_filter("W-CUR")]
            )

        query_arg = find.call_args[0][0]
        assert query_arg == {
            "$or": [
                {"_id": {"$in": ["W-CUR"]}},
                {"identifiers": {"$in": ["W-CUR"]}},
            ]
        }
        # source collection comes from the lookup config, not the queried collection
        assert (
            mock_storage.db.__getitem__.call_args[0][0]
            == "bibliographic_entities_actual"
        )

    def test_no_source_doc_yields_empty_selection(self):
        mock_storage = MagicMock()
        mock_storage.db.__getitem__.return_value.find.return_value = []
        with patch("resources.base_filter_resource.StorageManager") as mock_sm:
            mock_sm.return_value.get_db_engine.return_value = mock_storage
            resource = self._make_resource()
            new_query, did_resolve = resource._resolve_source_relation_lookups(
                [self._forward_lookup_filter()]
            )

        assert did_resolve is True
        assert new_query[0]["key"] == ["vlacc:1|id"]
        assert new_query[0]["value"] == []

    def test_unmarked_lookup_left_untouched(self):
        resource = self._make_resource()
        query = [
            {
                "type": "selection",
                "key": ["x"],
                "value": "v",
                "lookup": {
                    "from": "c",
                    "local_field": "id",
                    "foreign_field": "f",
                    "as": "a",
                },
            }
        ]
        new_query, did_resolve = resource._resolve_source_relation_lookups(query)

        assert did_resolve is False
        assert new_query == query

    def test_query_without_lookup_is_passthrough(self):
        resource = self._make_resource()
        query = [{"type": "selection", "key": "type", "value": ["work_word"]}]
        new_query, did_resolve = resource._resolve_source_relation_lookups(query)

        assert did_resolve is False
        assert new_query == query

    def test_extract_nested_values_descends_into_lists(self):
        resource = self._make_resource()
        doc = {"properties": {"ref_related_works": {"value": ["W-A", "W-B"]}}}
        assert resource._extract_nested_values(
            doc, "properties.ref_related_works.value"
        ) == ["W-A", "W-B"]
        # missing path → empty, no error
        assert resource._extract_nested_values({}, "a.b.c") == []


class TestNegatedAndRegexFiltersDeferredToMongo:
    """Typesense has no substring-negation operator and searches a regex pattern
    as a literal term, so `match_not` and `regex` filters must be deferred to the
    MongoDB engine (ContainsNotMatcher / RegexMatcher) instead of being silently
    run as a positive full-text search."""

    def test_match_not_selection_is_not_a_text_filter(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.original_headtitle.value"],
                    "value": "wilder",
                    "match_exact": False,
                    "match_not": True,
                },
            ]

            text, _, exact, remaining = resource._classify_filters_for_typesense(query)

            assert text == []
            assert exact == []
            assert len(remaining) == 1
            assert remaining[0]["match_not"] is True

    def test_match_not_text_is_not_a_text_filter(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                    "match_not": True,
                },
            ]

            text, _, _, remaining = resource._classify_filters_for_typesense(query)

            assert text == []
            assert len(remaining) == 1

    def test_regex_filter_is_not_a_text_filter(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "^wil",
                    "match_exact": False,
                    "regex": True,
                },
            ]

            text, _, _, remaining = resource._classify_filters_for_typesense(query)

            assert text == []
            assert len(remaining) == 1
            assert remaining[0]["regex"] is True

    def test_match_not_with_explicit_false_still_uses_typesense(
        self, flask_app, resource
    ):
        """`match_not: False` is the normal positive search - it must not be
        pushed off the Typesense fast path."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.name.value"],
                    "value": "mozart",
                    "match_exact": False,
                    "match_not": False,
                },
            ]

            text, _, _, remaining = resource._classify_filters_for_typesense(query)

            assert len(text) == 1
            assert remaining == []

    def test_match_not_only_query_runs_entirely_on_mongo(
        self, flask_app, resource, mock_filter_engine
    ):
        """A match_not filter plus a type filter leaves nothing for Typesense, so
        the whole original query goes to the Mongo engine."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.original_headtitle.value"],
                    "value": "wilder",
                    "match_exact": False,
                    "match_not": True,
                },
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word", "work_serial"],
                    "match_exact": True,
                },
            ]

            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch(
                    "resources.base_filter_resource.typesense_search_all_ids"
                ) as mock_ts_all,
            ):
                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.original_headtitle.value"],
                    },
                )

                mock_ts.assert_not_called()
                mock_ts_all.assert_not_called()
                # The unmodified query - negation included - reaches Mongo.
                passed_filters = mock_filter_engine.filter.call_args[0][0]
                assert any(f.get("match_not") for f in passed_filters)

    def test_match_not_alongside_positive_text_filter_is_applied_by_mongo(
        self, flask_app, resource, mock_filter_engine
    ):
        """Typesense resolves the positive term; Mongo applies the negation on top
        of the returned ids."""
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "text",
                    "key": ["vlacc:1|properties.original_headtitle.value"],
                    "value": "huis",
                    "match_exact": False,
                },
                {
                    "type": "selection",
                    "key": ["vlacc:1|properties.original_headtitle.value"],
                    "value": "wilder",
                    "match_exact": False,
                    "match_not": True,
                },
            ]

            with patch(
                "resources.base_filter_resource.typesense_search_all_ids"
            ) as mock_ts_all:
                mock_ts_all.return_value = make_ts_result(["id1", "id2"], 2)

                resource._execute_typesense_accelerated_search(
                    query,
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.original_headtitle.value"],
                    },
                )

                # Only the positive term is sent to Typesense.
                assert mock_ts_all.call_args[0][1] == "huis"

                passed_filters = mock_filter_engine.filter.call_args[0][0]
                assert any(f.get("match_not") for f in passed_filters)
                id_filter = next(f for f in passed_filters if f.get("key") == "_id")
                assert id_filter["value"] == ["id1", "id2"]


class TestTypoToleranceAndTokenDropOptions:
    """``no_typo_fields`` / ``drop_tokens_threshold`` from the typesense config
    must reach the Typesense client so identifier searches never return a
    "nearest" match and multi-word queries keep AND semantics."""

    TEXT_FILTER = {
        "type": "text",
        "key": ["vlacc:1|properties.isbn_group.value.isbn"],
        "value": "9789000000000",
        "match_exact": False,
    }

    def test_build_query_exposes_search_options_from_config(self, resource):
        config = {
            "collection": "entities",
            "search_fields": ["properties.isbn_group.value.isbn"],
            "no_typo_fields": ["properties.isbn_group.value.isbn"],
            "drop_tokens_threshold": 0,
            "max_candidates": 50,
        }
        with patch("resources.base_filter_resource.typesense_ensure_collection"):
            *_, search_options = resource._build_typesense_query(
                [self.TEXT_FILTER], [], config
            )
        assert search_options == {
            "no_typo_fields": ["properties.isbn_group.value.isbn"],
            "drop_tokens_threshold": 0,
            "max_candidates": 50,
        }

    def test_build_query_passes_array_fields_to_ensure_collection(self, resource):
        config = {
            "collection": "entities",
            "search_fields": ["properties.isbn_group.value.isbn"],
            "array_fields": ["properties.isbn_group.value.isbn"],
            "group_fields": ["properties.isbn_group.value.isbn"],
        }
        with patch(
            "resources.base_filter_resource.typesense_ensure_collection"
        ) as mock_ensure:
            resource._build_typesense_query([self.TEXT_FILTER], [], config)
        mock_ensure.assert_called_once_with(
            "entities",
            facet_fields=[],
            infix_fields=[],
            array_fields=["properties.isbn_group.value.isbn"],
            sort_fields=[],
            group_fields=["properties.isbn_group.value.isbn"],
        )

    def test_build_query_search_options_empty_when_not_configured(self, resource):
        config = {"collection": "entities", "search_fields": ["properties.name.value"]}
        with patch("resources.base_filter_resource.typesense_ensure_collection"):
            *_, search_options = resource._build_typesense_query(
                [self.TEXT_FILTER], [], config
            )
        assert search_options == {}

    def test_execute_forwards_options_to_typesense_search(self, resource):
        with patch("resources.base_filter_resource.typesense_search") as mock_ts:
            mock_ts.return_value = make_ts_result([], 0)
            resource._execute_typesense_search(
                "entities",
                "9789000000000",
                "properties_isbn_group_value_isbn",
                None,
                False,
                0,
                20,
                search_options={
                    "no_typo_fields": ["properties.isbn_group.value.isbn"],
                    "drop_tokens_threshold": 0,
                    "max_candidates": 50,
                },
            )
        kwargs = mock_ts.call_args.kwargs
        assert kwargs["no_typo_fields"] == ["properties.isbn_group.value.isbn"]
        assert kwargs["drop_tokens_threshold"] == 0
        assert kwargs["max_candidates"] == 50

    def test_execute_forwards_options_to_search_all_ids(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids"
        ) as mock_ts:
            mock_ts.return_value = make_ts_result([], 0)
            resource._execute_typesense_search(
                "entities",
                "9789000000000",
                "properties_isbn_group_value_isbn",
                None,
                True,
                0,
                20,
                search_options={"drop_tokens_threshold": 0, "max_candidates": 50},
            )
        kwargs = mock_ts.call_args.kwargs
        assert kwargs["drop_tokens_threshold"] == 0
        assert kwargs["no_typo_fields"] is None
        assert kwargs["max_candidates"] == 50

    def test_accelerated_search_passes_options_end_to_end(self, flask_app, resource):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            with (
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
                patch("resources.base_filter_resource.typesense_ensure_collection"),
            ):
                mock_ts.return_value = make_ts_result([], 0)
                resource._execute_typesense_accelerated_search(
                    [self.TEXT_FILTER],
                    "entities",
                    {
                        "enabled": True,
                        "collection": "entities",
                        "search_fields": ["properties.isbn_group.value.isbn"],
                        "no_typo_fields": ["properties.isbn_group.value.isbn"],
                        "drop_tokens_threshold": 0,
                        "max_candidates": 50,
                    },
                )
            kwargs = mock_ts.call_args.kwargs
            assert kwargs["no_typo_fields"] == ["properties.isbn_group.value.isbn"]
            assert kwargs["drop_tokens_threshold"] == 0
            assert kwargs["max_candidates"] == 50


class TestWildcardQueryBy:
    SEARCH_FIELDS = [
        "properties.title.value",
        "properties.ref_series.value",
        "properties.ref_uniform_titles.value",
    ]
    TS_CONFIG = {
        "enabled": True,
        "collection": "entities",
        "search_fields": SEARCH_FIELDS,
        "no_typo_fields": ["properties.ref_series.value"],
    }

    def _build(self, resource, text_filters, exact_match_filters=None):
        with patch("resources.base_filter_resource.typesense_ensure_collection"):
            return resource._build_typesense_query(
                text_filters,
                ["work_word"],
                self.TS_CONFIG,
                exact_match_filters=exact_match_filters,
            )

    def test_filter_only_query_does_not_send_all_search_fields(self, resource):
        _, query_by, search_terms, filter_by, *_ = self._build(
            resource,
            [],
            [
                (
                    [
                        "properties_ref_series_value",
                        "properties_ref_uniform_titles_value",
                    ],
                    ["T-1"],
                )
            ],
        )

        assert search_terms == "*"
        assert query_by == ""
        assert "properties_ref_series_value:=T-1" in filter_by

    def test_text_query_without_keys_still_searches_all_search_fields(self, resource):
        _, query_by, search_terms, *_ = self._build(
            resource, [{"type": "text", "key": "", "value": "mars"}]
        )

        assert search_terms == "mars"
        assert query_by == (
            "properties_title_value,properties_ref_series_value,"
            "properties_ref_uniform_titles_value"
        )

    def test_filter_only_request_passes_empty_query_by_to_typesense(
        self, flask_app, resource
    ):
        with flask_app.test_request_context(
            "/entities/filter?limit=20&skip=0",
            method="POST",
            content_type="application/json",
        ):
            query = [
                {
                    "type": "selection",
                    "key": "type",
                    "value": ["work_word"],
                    "match_exact": True,
                },
                {
                    "type": "selection",
                    "key": [
                        "vlacc:1|properties.ref_series.value",
                        "vlacc:1|properties.ref_uniform_titles.value",
                    ],
                    "value": ["T-1"],
                    "match_exact": True,
                    "operator": "or",
                },
            ]
            with (
                patch("resources.base_filter_resource.typesense_ensure_collection"),
                patch("resources.base_filter_resource.typesense_search") as mock_ts,
            ):
                mock_ts.return_value = make_ts_result([], 0)
                resource._execute_typesense_accelerated_search(
                    query, "entities", self.TS_CONFIG
                )

            assert mock_ts.call_args[0][1] == "*"
            assert mock_ts.call_args[0][2] == ""
            assert (
                "properties_ref_uniform_titles_value:=T-1"
                in (mock_ts.call_args.kwargs["filter_by"])
            )


class TestOrderedDistinctGroups:
    """A distinct_by on a non-faceted field ordered by another field lists groups.

    Typesense cannot pick the first document per distinct value in a given
    order, so the request goes straight to MongoDB. Unordered distinct_by
    requests (filter dropdowns) keep their current route.
    """

    QUERY = [
        {
            "type": "text",
            "key": ["vlacc:1|properties.participants.value"],
            "value": "user-1",
        },
        {
            "type": "text",
            "key": ["vlacc:1|properties.category.value"],
            "value": "*",
            "distinct_by": "properties.category.value",
        },
        {"type": "type", "value": "comment"},
    ]
    CONFIG = {
        "enabled": True,
        "collection": "entities",
        "search_fields": ["properties.participants.value"],
        "facet_fields": ["type"],
    }

    def _run(self, flask_app, resource, url):
        with flask_app.test_request_context(
            url, method="POST", content_type="application/json"
        ):
            with (
                patch.object(resource, "_relation_aware_search") as mock_ts,
                patch.object(
                    resource, "_execute_advanced_search_with_query_v2"
                ) as mock_mongo,
            ):
                mock_ts.return_value = make_ts_result([], 0)
                mock_mongo.return_value = {
                    "results": [],
                    "count": 0,
                    "skip": 0,
                    "limit": 20,
                }
                resource._execute_typesense_accelerated_search(
                    self.QUERY, "entities", self.CONFIG
                )
                return mock_ts, mock_mongo

    def test_ordered_distinct_by_runs_on_mongo(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=10&skip=0"
            "&order_by=properties.last_activity_at.value&asc=0",
        )

        mock_mongo.assert_called_once_with(self.QUERY, "entities")
        mock_ts.assert_not_called()

    def test_unordered_distinct_by_keeps_typesense_route(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app, resource, "/entities/filter?limit=10&skip=0"
        )

        mock_ts.assert_called_once()
        mock_mongo.assert_not_called()


class TestDistinctOptionsOrderedByOwnField:
    """Filter-dropdown options are distinct values ordered by that same field.

    Typesense groups on the field, sorting the groups on it when the field is
    sortable, so the options never need a Mongo $group over the whole
    collection. Ordering groups by another field stays on Mongo."""

    CONFIG = {
        "enabled": True,
        "collection": "entities",
        "search_fields": [
            "properties.name.value",
            "properties.non_preferred_name.value",
        ],
        "sort_fields": ["properties.name.value"],
        "array_fields": ["properties.non_preferred_name.value"],
    }

    def _query(self, value="*", distinct_by="properties.name.value"):
        return [
            {
                "type": "text",
                "key": ["vlacc:1|properties.name.value"],
                "value": value,
                "distinct_by": distinct_by,
                "match_exact": False,
                "operator": "or",
            },
            {
                "type": "text",
                "key": ["vlacc:1|properties.non_preferred_name.value"],
                "value": value,
                "distinct_by": "properties.non_preferred_name.value",
                "match_exact": False,
                "operator": "or",
            },
            {"type": "type", "value": "person", "operator": "and"},
        ]

    def _run(self, flask_app, resource, url, query, ts_down=False, config=None):
        with (
            flask_app.test_request_context(
                url, method="POST", content_type="application/json"
            ),
            patch("resources.base_filter_resource.typesense_search") as mock_ts,
            patch("resources.base_filter_resource.typesense_ensure_collection"),
            patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo,
            patch.object(resource, "_fetch_documents_from_mongo", return_value=[]),
        ):
            mock_ts.return_value = None if ts_down else make_ts_result(["id1"], 1)
            mock_mongo.return_value = {
                "results": [],
                "count": 0,
                "skip": 0,
                "limit": 20,
            }
            resource._execute_typesense_accelerated_search(
                query, "entities", config or self.CONFIG
            )
            return mock_ts, mock_mongo

    def test_options_are_grouped_and_sorted_in_typesense(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=properties.name.value&asc=1",
            self._query(),
        )

        mock_mongo.assert_not_called()
        kwargs = mock_ts.call_args.kwargs
        assert (
            kwargs["group_by"]
            == "properties_name_value,properties_non_preferred_name_value"
        )
        assert kwargs["sort_by"] == "properties_name_value(missing_values: last):asc"

    def test_typed_options_are_sorted_instead_of_by_relevance(
        self, flask_app, resource
    ):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=properties.name.value&asc=0",
            self._query("peeters"),
        )

        mock_mongo.assert_not_called()
        assert (
            mock_ts.call_args.kwargs["sort_by"]
            == "properties_name_value(missing_values: last):desc"
        )

    def test_options_of_an_unsortable_field_are_grouped_unsorted(
        self, flask_app, resource
    ):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=properties.name.value&asc=1",
            self._query(),
            config={**self.CONFIG, "sort_fields": []},
        )

        mock_mongo.assert_not_called()
        kwargs = mock_ts.call_args.kwargs
        assert (
            kwargs["group_by"]
            == "properties_name_value,properties_non_preferred_name_value"
        )
        assert kwargs["sort_by"] is None

    def test_options_of_an_array_field_are_grouped_unsorted(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0"
            "&order_by=properties.non_preferred_name.value&asc=1",
            self._query(distinct_by="properties.non_preferred_name.value"),
            config={
                **self.CONFIG,
                "sort_fields": ["properties.non_preferred_name.value"],
            },
        )

        mock_mongo.assert_not_called()
        kwargs = mock_ts.call_args.kwargs
        assert kwargs["group_by"] == "properties_non_preferred_name_value"
        assert kwargs["sort_by"] is None

    def test_rejected_sort_retries_the_grouping_unsorted(self, flask_app, resource):
        with (
            flask_app.test_request_context(
                "/entities/filter?limit=20&skip=0&order_by=properties.name.value&asc=1",
                method="POST",
                content_type="application/json",
            ),
            patch("resources.base_filter_resource.typesense_search") as mock_ts,
            patch("resources.base_filter_resource.typesense_ensure_collection"),
            patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo,
            patch.object(resource, "_fetch_documents_from_mongo", return_value=[]),
        ):
            mock_ts.side_effect = [None, make_ts_result(["id1"], 1)]
            resource._execute_typesense_accelerated_search(
                self._query(), "entities", self.CONFIG
            )

        mock_mongo.assert_not_called()
        first, retry = mock_ts.call_args_list
        assert first.kwargs["sort_by"] is not None
        assert retry.kwargs["sort_by"] is None
        assert (
            retry.kwargs["group_by"]
            == "properties_name_value,properties_non_preferred_name_value"
        )

    def test_typesense_failure_falls_back_to_mongo(self, flask_app, resource):
        query = self._query()
        _, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=properties.name.value&asc=1",
            query,
            ts_down=True,
        )

        mock_mongo.assert_called_once_with(query, "entities")

    def test_options_group_on_every_distinct_by_key(self, flask_app, resource):
        query = [
            {
                "type": "text",
                "key": [f"vlacc:1|properties.{key}.value"],
                "value": "heelal",
                "distinct_by": f"properties.{key}.value",
                "match_exact": False,
                "operator": "or",
            }
            for key in ["name", "title", "name"]
        ] + [{"type": "type", "value": "nomen", "operator": "and"}]
        config = {
            **self.CONFIG,
            "search_fields": ["properties.name.value", "properties.title.value"],
        }

        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=&asc=0",
            query,
            config=config,
        )

        mock_mongo.assert_not_called()
        assert (
            mock_ts.call_args.kwargs["group_by"]
            == "properties_name_value,properties_title_value"
        )


class TestTypesenseSorting:
    """Lists without a search term are ordered by Typesense on a configured
    sort field, documents without a value last in both directions; a search
    term keeps relevance; an unsortable field goes to Mongo."""

    EXACT_QUERY = [
        {
            "type": "selection",
            "key": "type",
            "value": ["work_word", "work_serial"],
            "match_exact": True,
        },
        {
            "type": "selection",
            "key": ["vlacc:1|properties.ref_authors.value"],
            "value": ["PERS-1"],
            "match_exact": True,
        },
    ]
    TEXT_QUERY = [
        {"type": "type", "value": "work_word", "match_exact": True},
        {
            "type": "text",
            "key": ["vlacc:1|properties.original_headtitle.value"],
            "value": "gedichten",
            "match_exact": False,
        },
    ]
    CONFIG = {
        "enabled": True,
        "collection": "entities",
        "search_fields": [
            "properties.ref_authors.value",
            "properties.original_headtitle.value",
        ],
        "sort_fields": [
            "properties.original_headtitle.value",
            "audit.updated.at",
        ],
    }

    def _run(self, flask_app, resource, url, query):
        with (
            flask_app.test_request_context(
                url, method="POST", content_type="application/json"
            ),
            patch("resources.base_filter_resource.typesense_search") as mock_ts,
            patch("resources.base_filter_resource.typesense_ensure_collection"),
            patch.object(
                resource, "_execute_advanced_search_with_query_v2"
            ) as mock_mongo,
            patch.object(resource, "_fetch_documents_from_mongo", return_value=[]),
        ):
            mock_ts.return_value = make_ts_result(["id1"], 1)
            mock_mongo.return_value = {
                "results": [],
                "count": 0,
                "skip": 0,
                "limit": 20,
            }
            resource._execute_typesense_accelerated_search(
                query, "entities", self.CONFIG
            )
            return mock_ts, mock_mongo

    def test_list_without_search_term_sorts_ascending_in_typesense(
        self, flask_app, resource
    ):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0"
            "&order_by=properties.original_headtitle.value&asc=1",
            self.EXACT_QUERY,
        )

        mock_mongo.assert_not_called()
        assert (
            mock_ts.call_args.kwargs["sort_by"]
            == "properties_original_headtitle_value(missing_values: last):asc"
        )

    def test_list_without_search_term_sorts_descending_in_typesense(
        self, flask_app, resource
    ):
        mock_ts, _ = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=audit.updated.at&asc=0",
            self.EXACT_QUERY,
        )

        assert (
            mock_ts.call_args.kwargs["sort_by"]
            == "audit_updated_at(missing_values: last):desc"
        )

    def test_search_term_keeps_relevance(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0"
            "&order_by=properties.original_headtitle.value&asc=1",
            self.TEXT_QUERY,
        )

        mock_mongo.assert_not_called()
        assert mock_ts.call_args.kwargs.get("sort_by") is None

    def test_unsortable_field_without_search_term_runs_on_mongo(
        self, flask_app, resource
    ):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=id&asc=1",
            self.EXACT_QUERY,
        )

        mock_ts.assert_not_called()
        mock_mongo.assert_called_once_with(self.EXACT_QUERY, "entities")

    def test_without_order_by_keeps_typesense_order(self, flask_app, resource):
        mock_ts, mock_mongo = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0&order_by=&asc=1",
            self.EXACT_QUERY,
        )

        mock_mongo.assert_not_called()
        assert mock_ts.call_args.kwargs.get("sort_by") is None

    def test_multiple_sortable_keys_are_combined(self, flask_app, resource):
        mock_ts, _ = self._run(
            flask_app,
            resource,
            "/entities/filter?limit=20&skip=0"
            "&order_by=properties.original_headtitle.value,audit.updated.at&asc=1",
            self.EXACT_QUERY,
        )

        assert (
            mock_ts.call_args.kwargs["sort_by"]
            == "properties_original_headtitle_value(missing_values: last):asc,"
            "audit_updated_at(missing_values: last):asc"
        )
