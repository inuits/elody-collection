from unittest.mock import MagicMock, patch

import pytest
from werkzeug.exceptions import HTTPException

SERIES_LOOKUP = {
    "from": "entities_actual",
    "local_field": "properties.ref_series.value",
    "foreign_field": "identifiers",
    "as": "lookup.virtual_relations.ref_series",
}
SERIES_TITLE_KEY = [
    "vlacc:1|lookup.virtual_relations.ref_series.properties.title.value"
]
TS_CONFIG = {
    "enabled": True,
    "collection": "entities",
    "search_fields": [
        "properties.original_headtitle.value",
        "properties.title.value",
        "properties.name.value",
        "properties.ref_series.value",
    ],
}


def contains_lookup_filter(value="verhaal", **extra):
    return {
        "type": "text",
        "key": SERIES_TITLE_KEY,
        "value": value,
        "match_exact": False,
        "lookup": dict(SERIES_LOOKUP),
        "lookup_types": ["title"],
        **extra,
    }


def existing_lookup_filter(value="verhaal", **extra):
    lookup_filter = contains_lookup_filter(value, **extra)
    del lookup_filter["lookup_types"]
    return lookup_filter


@pytest.fixture
def flask_app():
    from flask import Flask

    app = Flask(__name__)
    app.config["TESTING"] = True
    return app


@pytest.fixture
def lookup_storage():
    storage = MagicMock()
    storage.db.__getitem__.return_value.find.return_value = [
        {"_id": "uuid-t1", "identifiers": ["uuid-t1", "T-868ZAXFBC0"]},
    ]
    return storage


@pytest.fixture
def resource(lookup_storage):
    with (
        patch("resources.base_filter_resource.FilterManagerV2"),
        patch("resources.base_filter_resource.StorageManager") as storage_manager,
        patch("resources.base_filter_resource.get_object_configuration_mapper"),
    ):
        storage_manager.return_value.get_db_engine.return_value = lookup_storage
        from resources.base_filter_resource import BaseFilterResource

        res = BaseFilterResource.__new__(BaseFilterResource)
        res.filter_engine_v2 = MagicMock()
        yield res


class TestContainsLookupResolution:
    def test_searches_only_the_field_named_by_the_key(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(contains_lookup_filter(), TS_CONFIG)

        args, kwargs = search_all_ids.call_args
        assert args[1] == "verhaal"
        assert args[2] == "properties_title_value"

    def test_searches_every_indexed_field_named_by_the_keys(self, resource):
        lookup_filter = contains_lookup_filter()
        lookup_filter["key"] = [
            "vlacc:1|lookup.virtual_relations.ref_series.properties.title.value",
            "vlacc:1|lookup.virtual_relations.ref_series.properties.name.value",
        ]
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(lookup_filter, TS_CONFIG)

        assert (
            search_all_ids.call_args[0][2]
            == "properties_title_value,properties_name_value"
        )
        assert search_all_ids.call_args.kwargs["no_typo_fields"] == [
            "properties.title.value",
            "properties.name.value",
        ]

    def test_matches_all_words_without_typos(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(
                contains_lookup_filter("tweede wereldoorlog"), TS_CONFIG
            )

        kwargs = search_all_ids.call_args.kwargs
        assert kwargs["drop_tokens_threshold"] == 0
        assert kwargs["no_typo_fields"] == ["properties.title.value"]

    def test_scopes_the_search_to_the_lookup_types(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(
                contains_lookup_filter(lookup_types=["title"]), TS_CONFIG
            )

        assert search_all_ids.call_args.kwargs["filter_by"] == "type:=title"

    def test_resolves_to_an_exact_filter_on_the_local_field(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ):
            resolved = resource._resolve_lookup_via_typesense(
                contains_lookup_filter(), TS_CONFIG
            )

        assert resolved["key"] == "properties.ref_series.value"
        assert set(resolved["value"]) == {"uuid-t1", "T-868ZAXFBC0"}
        assert resolved["match_exact"] is True
        assert not resolved.get("match_not")

    def test_contains_not_keeps_match_not_on_the_resolved_filter(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ):
            resolved = resource._resolve_lookup_via_typesense(
                contains_lookup_filter(match_not=True), TS_CONFIG
            )

        assert resolved["match_not"] is True
        assert resolved["match_exact"] is True

    def test_too_many_related_matches_is_rejected(self, resource):
        config = {**TS_CONFIG, "lookup_max_ids": 2}
        with (
            patch(
                "resources.base_filter_resource.typesense_search_all_ids",
                return_value={"ids": ["a", "b", "c"], "count": 3},
            ),
            pytest.raises(HTTPException) as error,
        ):
            resource._resolve_lookup_via_typesense(contains_lookup_filter(), config)

        assert error.value.code == 400

    def test_unindexed_lookup_field_keeps_searching_all_search_fields(
        self, resource
    ):
        lookup_filter = contains_lookup_filter()
        lookup_filter["key"] = [
            "vlacc:1|lookup.virtual_relations.ref_series.properties.unknown.value"
        ]
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(lookup_filter, TS_CONFIG)

        assert search_all_ids.call_args[0][2] == ",".join(
            field.replace(".", "_") for field in TS_CONFIG["search_fields"]
        )

    def test_lookup_without_lookup_types_keeps_the_existing_search(self, resource):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": ["uuid-t1"], "count": 1},
        ) as search_all_ids:
            resource._resolve_lookup_via_typesense(existing_lookup_filter(), TS_CONFIG)

        args, kwargs = search_all_ids.call_args
        assert args[2] == ",".join(
            field.replace(".", "_") for field in TS_CONFIG["search_fields"]
        )
        assert kwargs == {}

    def test_lookup_without_lookup_types_and_no_match_is_not_resolved(
        self, resource
    ):
        with patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": [], "count": 0},
        ):
            assert (
                resource._resolve_lookup_via_typesense(
                    existing_lookup_filter("*"), TS_CONFIG
                )
                is None
            )


class TestContainsNotLookupClassification:
    def test_lookup_with_match_not_is_resolved_like_a_text_filter(self, resource):
        text_filters, _, _, remaining = resource._classify_filters_for_typesense(
            [contains_lookup_filter(match_not=True)]
        )

        assert text_filters == [contains_lookup_filter(match_not=True)]
        assert remaining == []

    def test_lookup_without_lookup_types_and_match_not_stays_a_remaining_filter(
        self, resource
    ):
        existing = existing_lookup_filter(match_not=True)
        text_filters, _, _, remaining = resource._classify_filters_for_typesense(
            [existing]
        )

        assert text_filters == []
        assert remaining == [existing]

    def test_plain_text_with_match_not_stays_a_remaining_filter(self, resource):
        plain = {
            "type": "text",
            "key": ["vlacc:1|properties.title.value"],
            "value": "oorlog",
            "match_exact": False,
            "match_not": True,
        }
        text_filters, _, _, remaining = resource._classify_filters_for_typesense(
            [plain]
        )

        assert text_filters == []
        assert remaining == [plain]


TITLE_TEXT_FILTER = {
    "type": "text",
    "key": ["vlacc:1|properties.original_headtitle.value"],
    "value": "tweede wereldoorlog",
    "match_exact": False,
}
WORK_TYPE_FILTER = {
    "type": "selection",
    "key": "type",
    "value": ["work_word"],
    "match_exact": True,
}


def run_overview_search(flask_app, resource, query, resolved_ids, config=TS_CONFIG):
    with (
        flask_app.test_request_context("/?skip=0&limit=20"),
        patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": resolved_ids, "count": len(resolved_ids)},
        ),
        patch("resources.base_filter_resource.typesense_ensure_collection"),
        patch.object(
            resource,
            "_execute_typesense_search",
            return_value={"ids": ["work-1"], "count": 1},
        ) as ts_search,
        patch.object(resource, "_fetch_documents_from_mongo", return_value=[]),
        patch.object(resource, "_add_cors_headers"),
        patch.object(
            resource, "_inject_api_urls_into_entities", side_effect=lambda x: x
        ),
    ):
        resource.filter_engine_v2.filter.return_value = {
            "results": [],
            "count": 0,
            "skip": 0,
            "limit": 20,
        }
        resource._execute_typesense_accelerated_search(query, "entities", config)
    return ts_search


def mongo_series_filter(resource):
    if not resource.filter_engine_v2.filter.called:
        return None
    return next(
        (
            f
            for f in resource.filter_engine_v2.filter.call_args[0][0]
            if f.get("key") == "properties.ref_series.value"
        ),
        None,
    )


class TestContainsLookupInOverviewSearch:
    def test_series_text_no_longer_leaks_into_the_title_search(
        self, flask_app, resource
    ):
        ts_search = run_overview_search(
            flask_app,
            resource,
            [TITLE_TEXT_FILTER, contains_lookup_filter(), WORK_TYPE_FILTER],
            ["uuid-t1"],
        )

        _, search_terms, query_by = ts_search.call_args[0][:3]
        assert search_terms == "tweede wereldoorlog"
        assert query_by == "properties_original_headtitle_value"

    def test_resolved_series_is_filtered_in_typesense_like_an_exact_filter(
        self, flask_app, resource
    ):
        ts_search = run_overview_search(
            flask_app,
            resource,
            [TITLE_TEXT_FILTER, contains_lookup_filter(), WORK_TYPE_FILTER],
            ["uuid-t1"],
        )

        filter_by = ts_search.call_args[0][3]
        assert "properties_ref_series_value:=" in filter_by
        assert "T-868ZAXFBC0" in filter_by
        assert mongo_series_filter(resource) is None

    def test_contains_not_excludes_the_resolved_series_in_mongo(
        self, flask_app, resource
    ):
        run_overview_search(
            flask_app,
            resource,
            [contains_lookup_filter(match_not=True), WORK_TYPE_FILTER],
            ["uuid-t1"],
        )

        series_filter = mongo_series_filter(resource)
        assert "T-868ZAXFBC0" in series_filter["value"]
        assert series_filter["match_exact"] is True
        assert series_filter["match_not"] is True

    def test_no_related_match_returns_no_results_without_searching(
        self, flask_app, resource, lookup_storage
    ):
        lookup_storage.db.__getitem__.return_value.find.return_value = []
        with flask_app.test_request_context("/?skip=0&limit=20"), patch(
            "resources.base_filter_resource.typesense_search_all_ids",
            return_value={"ids": [], "count": 0},
        ):
            items = resource._execute_typesense_accelerated_search(
                [contains_lookup_filter(), WORK_TYPE_FILTER], "entities", TS_CONFIG
            )

        assert items == {"results": [], "count": 0, "skip": 0, "limit": 20}
        resource.filter_engine_v2.filter.assert_not_called()

    def test_contains_not_without_related_match_excludes_nothing(
        self, flask_app, resource, lookup_storage
    ):
        lookup_storage.db.__getitem__.return_value.find.return_value = []
        run_overview_search(
            flask_app,
            resource,
            [contains_lookup_filter(match_not=True), WORK_TYPE_FILTER],
            [],
        )

        assert mongo_series_filter(resource)["value"] == []

    def test_too_many_resolved_ids_for_a_typesense_filter_stay_in_mongo(
        self, flask_app, resource, lookup_storage
    ):
        lookup_storage.db.__getitem__.return_value.find.return_value = [
            {"_id": f"uuid-{i}", "identifiers": [f"T-{i:010d}"]} for i in range(500)
        ]
        ts_search = run_overview_search(
            flask_app,
            resource,
            [TITLE_TEXT_FILTER, contains_lookup_filter(), WORK_TYPE_FILTER],
            [f"uuid-{i}" for i in range(500)],
        )

        assert "properties_ref_series_value" not in (ts_search.call_args[0][3] or "")
        assert len(mongo_series_filter(resource)["value"]) == 500


class TestExactMatcherMatchNot:
    def test_list_value_with_match_not_excludes_every_value(self):
        from filters_v2.matchers.mongo_matchers import MongoMatchers

        assert MongoMatchers().exact(
            "properties.ref_series.value", ["A", "B"], match_not=True
        ) == {"properties.ref_series.value": {"$nin": ["A", "B"]}}

    def test_scalar_value_with_match_not_excludes_the_value(self):
        from filters_v2.matchers.mongo_matchers import MongoMatchers

        assert MongoMatchers().exact(
            "properties.ref_series.value", "A", match_not=True
        ) == {"properties.ref_series.value": {"$ne": "A"}}

    def test_exact_matcher_passes_match_not_through(self):
        from filters_v2.matchers.matchers import ExactMatcher

        assert ExactMatcher().match(
            "properties.ref_series.value", ["A"], match_exact=True, match_not=True
        ) == {"properties.ref_series.value": {"$nin": ["A"]}}

    def test_exact_matcher_without_match_not_is_unchanged(self):
        from filters_v2.matchers.matchers import ExactMatcher

        assert ExactMatcher().match(
            "properties.ref_series.value", ["A"], match_exact=True
        ) == {"properties.ref_series.value": {"$in": ["A"]}}
