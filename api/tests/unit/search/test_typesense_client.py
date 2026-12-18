"""Unit tests for typesense_client functions."""

from unittest.mock import MagicMock, patch

import search.typesense_client as tc
from search.typesense_client import (
    build_filter_by,
    build_type_filter,
    delete_document,
    get_nested_value,
    group_values,
    prepare_document_for_typesense,
    search,
    search_all_ids,
    upsert_document,
)


def _make_hit(doc_id):
    return {"document": {"_id": doc_id}}


def _make_search_result(ids, found):
    return {"hits": [_make_hit(i) for i in ids], "found": found}


def _make_grouped_result(groups, found):
    """Shape a group_by response: ``groups`` is a list of (group_key, [ids]).

    With group_by, Typesense reports the number of groups as ``found``.
    """
    return {
        "grouped_hits": [
            {"group_key": group_key, "hits": [_make_hit(i) for i in ids]}
            for group_key, ids in groups
        ],
        "found": found,
    }


class TestBuildTypeFilter:
    def test_empty_returns_none(self):
        assert build_type_filter([]) is None

    def test_none_returns_none(self):
        assert build_type_filter(None) is None

    def test_single_value_exact_match(self):
        assert build_type_filter(["work_word"]) == "type:=work_word"

    def test_multiple_values_array_syntax(self):
        assert build_type_filter(["work_word", "person"]) == "type:[work_word,person]"


class TestBuildFilterBy:
    def test_empty_returns_none(self):
        assert build_filter_by([], []) is None

    def test_type_only(self):
        assert build_filter_by(["person"], []) == "type:=person"

    def test_single_string_key_single_value(self):
        assert (
            build_filter_by([], [("properties_name_value", "Bach")])
            == "properties_name_value:=Bach"
        )

    def test_single_string_key_list_value(self):
        assert (
            build_filter_by([], [("properties_name_value", ["a", "b"])])
            == "properties_name_value:=[a,b]"
        )

    def test_value_with_space_is_backtick_quoted(self):
        assert (
            build_filter_by([], [("properties_name_value", "Bogaerts, Theo")])
            == "properties_name_value:=`Bogaerts, Theo`"
        )

    def test_multi_key_single_value_builds_or_group(self):
        result = build_filter_by(
            [], [(["properties_name_value", "properties_title_value"], "Bach")]
        )
        assert result == "(properties_name_value:=Bach || properties_title_value:=Bach)"

    def test_multi_key_list_value_builds_or_group(self):
        result = build_filter_by(
            [], [(["properties_name_value", "properties_title_value"], ["a", "b"])]
        )
        assert (
            result == "(properties_name_value:=[a,b] || properties_title_value:=[a,b])"
        )

    def test_multi_key_quotes_values_with_spaces(self):
        result = build_filter_by(
            [],
            [(["properties_name_value", "properties_title_value"], "Bogaerts, Theo")],
        )
        assert (
            result == "(properties_name_value:=`Bogaerts, Theo` || "
            "properties_title_value:=`Bogaerts, Theo`)"
        )

    def test_multi_key_combined_with_type_filter(self):
        result = build_filter_by(
            ["nomen", "person"],
            [(["properties_name_value", "properties_title_value"], "Bladmuziek")],
        )
        assert (
            result == "type:[nomen,person] && "
            "(properties_name_value:=Bladmuziek || properties_title_value:=Bladmuziek)"
        )

    def test_single_element_list_key_has_no_parens(self):
        result = build_filter_by([], [(["properties_name_value"], "Bach")])
        assert result == "properties_name_value:=Bach"

    def test_multi_key_empty_list_value_skipped(self):
        assert (
            build_filter_by(
                [], [(["properties_name_value", "properties_title_value"], [])]
            )
            is None
        )


class TestGetNestedValue:
    def test_single_key(self):
        assert get_nested_value({"name": "alice"}, "name") == "alice"

    def test_nested_key(self):
        obj = {"properties": {"name": {"value": "alice"}}}
        assert get_nested_value(obj, "properties.name.value") == "alice"

    def test_missing_key_returns_none(self):
        assert get_nested_value({"a": 1}, "b") is None

    def test_missing_nested_key_returns_none(self):
        assert get_nested_value({"a": {"b": 1}}, "a.c") is None

    def test_non_dict_intermediate_returns_none(self):
        assert get_nested_value({"a": "string"}, "a.b") is None

    def test_list_valued_property(self):
        obj = {"properties": {"title": [{"value": "My Production"}]}}
        assert get_nested_value(obj, "properties.title.value") == "My Production"

    def test_empty_list_returns_none(self):
        obj = {"properties": {"title": []}}
        assert get_nested_value(obj, "properties.title.value") is None

    def test_multi_valued_list_collects_all_elements(self):
        obj = {
            "properties": {
                "isbn_group": {
                    "value": [
                        {"isbn": "9789049202798"},
                        {"isbn": "9789049205416"},
                    ]
                }
            }
        }
        assert get_nested_value(obj, "properties.isbn_group.value.isbn") == [
            "9789049202798",
            "9789049205416",
        ]

    def test_multi_valued_list_skips_elements_missing_the_key(self):
        obj = {"tags": [{"name": "a"}, {"other": "x"}, {"name": "b"}]}
        assert get_nested_value(obj, "tags.name") == ["a", "b"]

    def test_multi_valued_list_of_scalars_at_leaf(self):
        obj = {"properties": {"ean": {"value": ["111", "222"]}}}
        assert get_nested_value(obj, "properties.ean.value") == ["111", "222"]

    def test_nested_lists_are_flattened(self):
        obj = {"groups": [{"codes": ["a", "b"]}, {"codes": ["c"]}]}
        assert get_nested_value(obj, "groups.codes") == ["a", "b", "c"]


class TestPrepareDocumentForTypesense:
    def test_basic_document(self):
        entity = {"_id": "ent-1", "type": "work_word"}
        result = prepare_document_for_typesense(entity, [])
        assert result == {"id": "ent-1", "_id": "ent-1", "type": "work_word"}

    def test_includes_search_fields(self):
        entity = {
            "_id": "ent-1",
            "type": "work_word",
            "properties": {"name": {"value": "alice"}},
        }
        result = prepare_document_for_typesense(entity, ["properties.name.value"])
        assert result["properties_name_value"] == "alice"

    def test_missing_field_excluded(self):
        entity = {"_id": "ent-1", "type": "work_word"}
        result = prepare_document_for_typesense(entity, ["properties.name.value"])
        assert "properties_name_value" not in result

    def test_non_string_value_converted(self):
        entity = {"_id": "ent-1", "type": "work_word", "count": 42}
        result = prepare_document_for_typesense(entity, ["count"])
        assert result["count"] == "42"

    def test_string_value_kept_as_is(self):
        entity = {"_id": "ent-1", "type": "work_word", "title": "hello"}
        result = prepare_document_for_typesense(entity, ["title"])
        assert result["title"] == "hello"

    def test_empty_type_defaults_to_empty_string(self):
        entity = {"_id": "ent-1"}
        result = prepare_document_for_typesense(entity, [])
        assert result["type"] == ""


class TestSearch:
    def test_returns_ids_and_count(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a", "b"], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "mars", "name")

        assert result["ids"] == ["a", "b"]
        assert result["count"] == 2
        assert set(result["highlights"]) == set(["a", "b"])

    def test_uses_offset_when_provided(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name", offset=20, per_page=10)

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["offset"] == 20
        assert "page" not in params
        assert params["per_page"] == 10

    def test_uses_page_when_no_offset(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name", page=3)

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["page"] == 3
        assert "offset" not in params

    def test_includes_filter_by(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name", filter_by="type:=work_word")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["filter_by"] == "type:=work_word"

    def test_no_filter_by_when_none(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "filter_by" not in params

    def test_returns_none_when_no_client(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert search("entities", "mars", "name") is None

    def test_returns_none_on_exception(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = Exception(
            "connection error"
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            assert search("entities", "mars", "name") is None

    def test_omits_highlight_fields_for_wildcard_query(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "*", "name,title,description")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "highlight_fields" not in params

    def test_includes_highlight_fields_for_text_query(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name,title")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["highlight_fields"] == "name,title"

    def test_omits_query_by_and_derived_params_when_query_by_is_empty(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search(
                "entities",
                "*",
                "",
                filter_by="type:=work_word",
                infix_fields=["name"],
                no_typo_fields=["name"],
            )

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "query_by" not in params
        assert "num_typos" not in params
        assert "infix" not in params
        assert params["filter_by"] == "type:=work_word"


class TestSearchAllIds:
    def test_single_page(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a", "b", "c"], 3
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids("entities", "mars", "name")

        assert result["ids"] == ["a", "b", "c"]
        assert result["count"] == 3
        assert set(result["highlights"]) == set(["a", "b", "c"])

    def test_paginates_multiple_pages(self):
        mock_client = MagicMock()
        page1_ids = [f"id{i}" for i in range(250)]
        page2_ids = [f"id{250 + i}" for i in range(50)]

        mock_client.collections.__getitem__.return_value.documents.search.side_effect = [
            _make_search_result(page1_ids, 300),
            _make_search_result(page2_ids, 300),
        ]

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids("entities", "mars", "name")

        assert result["count"] == 300
        assert len(result["ids"]) == 300

    def test_stops_after_the_first_page_when_found_exceeds_max_ids(self):
        mock_client = MagicMock()
        mock_search = mock_client.collections.__getitem__.return_value.documents.search
        mock_search.side_effect = [
            _make_search_result([f"id{i}" for i in range(250)], 900),
            _make_search_result([f"id{250 + i}" for i in range(250)], 900),
        ]

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids("entities", "de", "name", max_ids=500)

        assert mock_search.call_count == 1
        assert result["count"] == 900

    def test_stops_when_all_fetched(self):
        mock_client = MagicMock()
        mock_search = mock_client.collections.__getitem__.return_value.documents.search

        mock_search.side_effect = [
            _make_search_result([f"id{i}" for i in range(250)], 250),
        ]

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids("entities", "mars", "name")

        assert mock_search.call_count == 1
        assert result["count"] == 250

    def test_includes_filter_by(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search_all_ids("entities", "mars", "name", filter_by="type:=work_word")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["filter_by"] == "type:=work_word"

    def test_returns_none_when_no_client(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert search_all_ids("entities", "mars", "name") is None

    def test_returns_none_on_exception(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = Exception(
            "timeout"
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            assert search_all_ids("entities", "mars", "name") is None

    def test_omits_highlight_fields_for_wildcard_query(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search_all_ids("entities", "*", "name,title,description")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "highlight_fields" not in params

    def test_includes_highlight_fields_for_text_query(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search_all_ids("entities", "mars", "name,title")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["highlight_fields"] == "name,title"

    def test_omits_query_by_and_derived_params_when_query_by_is_empty(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search_all_ids(
                "entities",
                "*",
                "",
                filter_by="type:=work_word",
                infix_fields=["name"],
                no_typo_fields=["name"],
            )

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "query_by" not in params
        assert "num_typos" not in params
        assert "infix" not in params
        assert params["filter_by"] == "type:=work_word"


class TestSearchGroupBy:
    """A distinct_by dropdown groups by the field, so only groups that carry an
    actual value are distinct values: ``value: "*"`` means "field has a value"
    (Mongo: ``$nin: [None, ""]``). Typesense buckets the documents that lack the
    field under an empty group key — that bucket is not an option.
    """

    def test_returns_one_representative_id_per_group(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [(["Fictie"], ["a", "a2"]), (["Non-fictie"], ["b"])], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result["ids"] == ["a", "b"]
        assert result["count"] == 2
        assert result["highlights"] == {}

    def test_skips_group_of_documents_without_a_value(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [([], ["no_value"]), (["Fictie"], ["a"]), (["Non-fictie"], ["b"])], 3
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result["ids"] == ["a", "b"]
        assert result["count"] == 2
        assert result["highlights"] == {}

    def test_skips_group_with_blank_value(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [([""], ["empty"]), (["   "], ["blank"]), (["Fictie"], ["a"])], 3
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result == {"ids": ["a"], "count": 1, "highlights": {}}

    def test_skips_group_without_hits(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [(["Fictie"], []), (["Non-fictie"], ["b"])], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result == {"ids": ["b"], "count": 1, "highlights": {}}

    def test_count_never_goes_negative(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [([], ["no_value"])], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result == {"ids": [], "count": 0, "highlights": {}}

    def test_ungrouped_response_is_unaffected(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a", "b"], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "*", "literary_type", group_by="literary_type")

        assert result["ids"] == ["a", "b"]
        assert result["count"] == 2
        assert set(result["highlights"]) == set(["a", "b"])


class TestSearchGroupByMultipleFields:
    """Options over several distinct_by fields (name for a person, title for a
    nomen) group on all of them. Typesense leaves the fields a document lacks
    out of the group key, so its first entry is the first non-empty field: the
    option's label. Groups that only differ in a later field share that label
    and yield one option."""

    GROUP_BY = "properties_name_value,properties_title_value"

    def _search(self, groups, found):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            groups, found
        )
        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            return search("entities", "heelal", "q", group_by=self.GROUP_BY)

    def test_keeps_groups_whose_value_is_in_a_later_field(self):
        result = self._search(
            [(["Peeters, Jan"], ["person"]), (["Heelal in de kunst"], ["nomen"])], 2
        )

        assert result["ids"] == ["person", "nomen"]
        assert result["count"] == 2

    def test_groups_sharing_their_label_yield_one_option(self):
        result = self._search(
            [
                (["Heelal", ["Kosmos", "Ruimte"]], ["nomen1"]),
                (["Heelal", ["Kosmologie"]], ["nomen2"]),
                (["Heelal in de kunst"], ["nomen3"]),
            ],
            3,
        )

        assert result["ids"] == ["nomen1", "nomen3"]
        assert result["count"] == 2

    def test_search_all_ids_dedupes_labels_across_pages(self):
        mock_client = MagicMock()
        page1 = [([f"label{i}"], [f"id{i}"]) for i in range(250)]
        page2 = [(["label0", ["other"]], ["dup"]), (["label250"], ["id250"])]
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = [
            _make_grouped_result(page1, 252),
            _make_grouped_result(page2, 252),
        ]

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids("entities", "*", "q", group_by=self.GROUP_BY)

        assert "dup" not in result["ids"]
        assert len(result["ids"]) == 251
        assert result["count"] == 251


class TestSearchAllIdsGroupBy:
    def test_skips_group_of_documents_without_a_value(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [([], ["no_value"]), (["Fictie"], ["a"])], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids(
                "entities", "*", "literary_type", group_by="literary_type"
            )

        assert result == {"ids": ["a"], "count": 1, "highlights": {}}

    def test_pagination_is_not_cut_short_by_a_skipped_group(self):
        """A full page stays a full page for the loop: dropping the no-value group
        must not read as "last page" and truncate the remaining groups."""
        mock_client = MagicMock()
        page1 = [([], ["no_value"])] + [([f"value{i}"], [f"id{i}"]) for i in range(249)]
        page2 = [([f"value{250 + i}"], [f"id{250 + i}"]) for i in range(50)]
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = [
            _make_grouped_result(page1, 300),
            _make_grouped_result(page2, 300),
        ]

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search_all_ids(
                "entities", "*", "literary_type", group_by="literary_type"
            )

        assert len(result["ids"]) == 299
        assert result["count"] == 299


class TestGroupValues:
    def test_returns_value_and_representative_id_per_group(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [(["Fictie"], ["a"]), (["Non-fictie"], ["b"])], 2
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            pairs = group_values("entities", "literary_type")

        assert pairs == [("Fictie", "a"), ("Non-fictie", "b")]

    def test_skips_groups_without_a_value(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_grouped_result(
            [([], ["no_value"]), ([""], ["empty"]), (["Fictie"], ["a"])], 3
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            pairs = group_values("entities", "literary_type")

        assert pairs == [("Fictie", "a")]

    def test_returns_none_on_exception(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = Exception(
            "not a facet field"
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            assert group_values("entities", "literary_type") is None


class TestUpsertDocument:
    def test_upserts_document(self):
        mock_client = MagicMock()
        doc = {"id": "ent-1", "_id": "ent-1", "type": "work_word"}

        with (
            patch.object(tc, "get_typesense_client", return_value=mock_client),
            patch.object(tc, "ensure_collection") as mock_ensure,
        ):
            result = upsert_document("entities", doc)

        assert result is True
        mock_ensure.assert_called_once_with("entities")
        mock_client.collections.__getitem__.return_value.documents.upsert.assert_called_once_with(
            doc
        )

    def test_skips_when_no_client(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert upsert_document("entities", {"id": "ent-1"}) is False

    def test_retries_transient_failure_then_succeeds(self):
        mock_client = MagicMock()
        upsert = mock_client.collections.__getitem__.return_value.documents.upsert
        upsert.side_effect = [Exception("timeout"), None]

        with (
            patch.object(tc, "get_typesense_client", return_value=mock_client),
            patch.object(tc, "ensure_collection"),
            patch.object(tc, "sleep"),
        ):
            result = upsert_document("entities", {"id": "ent-1"})

        assert result is True
        assert upsert.call_count == 2

    def test_returns_false_and_logs_error_after_exhausting_retries(self):
        mock_client = MagicMock()
        upsert = mock_client.collections.__getitem__.return_value.documents.upsert
        upsert.side_effect = Exception("write error")

        with (
            patch.object(tc, "get_typesense_client", return_value=mock_client),
            patch.object(tc, "ensure_collection"),
            patch.object(tc, "sleep"),
            patch.object(tc, "log") as mock_log,
        ):
            result = upsert_document("entities", {"id": "ent-1"}, max_attempts=3)

        assert result is False
        assert upsert.call_count == 3
        mock_log.error.assert_called_once()


class TestDeleteDocument:
    def test_deletes_document(self):
        mock_client = MagicMock()

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            assert delete_document("entities", "ent-1") is True

        mock_client.collections.__getitem__.return_value.documents.__getitem__.return_value.delete.assert_called_once()

    def test_skips_when_no_client(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert delete_document("entities", "ent-1") is False

    def test_missing_document_counts_as_success(self):
        class ObjectNotFound(Exception):
            pass

        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.__getitem__.return_value.delete.side_effect = ObjectNotFound(
            "404"
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            assert delete_document("entities", "ent-1") is True

    def test_returns_false_and_logs_error_after_exhausting_retries(self):
        mock_client = MagicMock()
        delete = mock_client.collections.__getitem__.return_value.documents.__getitem__.return_value.delete
        delete.side_effect = Exception("write error")

        with (
            patch.object(tc, "get_typesense_client", return_value=mock_client),
            patch.object(tc, "sleep"),
            patch.object(tc, "log") as mock_log,
        ):
            assert delete_document("entities", "ent-1", max_attempts=3) is False

        assert delete.call_count == 3
        mock_log.error.assert_called_once()


class TestEnsureCollection:
    def test_creates_collection_when_not_exists(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )

        # Clear the cached set for this test
        tc._ensured_collections.discard("new_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection("new_col")

        mock_client.collections.create.assert_called_once_with(
            {"name": "new_col", "fields": [{"name": ".*", "type": "auto"}]}
        )

    def test_creates_collection_with_facet_fields(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )

        tc._ensured_collections.discard("facet_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection(
                "facet_col", facet_fields=["type", "properties.ref_genre.value"]
            )

        expected_fields = [
            {"name": ".*", "type": "auto"},
            {"name": "type", "type": "auto", "facet": True},
            {"name": "properties_ref_genre_value", "type": "auto", "facet": True},
        ]
        mock_client.collections.create.assert_called_once_with(
            {"name": "facet_col", "fields": expected_fields}
        )

        tc._ensured_collections.discard("facet_col")

        tc._ensured_collections.discard("new_col")

    def test_declares_array_fields_as_string_arrays(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )

        tc._ensured_collections.discard("array_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection(
                "array_col", array_fields=["properties.isbn_group.value.isbn"]
            )

        mock_client.collections.create.assert_called_once_with(
            {
                "name": "array_col",
                "fields": [
                    {"name": ".*", "type": "auto"},
                    {
                        "name": "properties_isbn_group_value_isbn",
                        "type": "string[]",
                        "optional": True,
                    },
                ],
            }
        )

        tc._ensured_collections.discard("array_col")

    def test_array_fields_keep_their_facet_and_infix_flags(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )

        tc._ensured_collections.discard("array_flags_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection(
                "array_flags_col",
                facet_fields=["properties.isbn_group.value.isbn"],
                infix_fields=["properties.ean_group.value.ean"],
                array_fields=[
                    "properties.isbn_group.value.isbn",
                    "properties.ean_group.value.ean",
                ],
            )

        mock_client.collections.create.assert_called_once_with(
            {
                "name": "array_flags_col",
                "fields": [
                    {"name": ".*", "type": "auto"},
                    {
                        "name": "properties_isbn_group_value_isbn",
                        "type": "string[]",
                        "facet": True,
                        "optional": True,
                    },
                    {
                        "name": "properties_ean_group_value_ean",
                        "type": "string[]",
                        "infix": True,
                        "optional": True,
                    },
                ],
            }
        )

        tc._ensured_collections.discard("array_flags_col")

    def _create(self, name, **kwargs):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )
        tc._ensured_collections.discard(name)
        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection(name, **kwargs)
        tc._ensured_collections.discard(name)
        return mock_client.collections.create.call_args.args[0]["fields"]

    def test_facet_fields_keep_their_sort_array_and_infix_flags(self):
        fields = self._create(
            "flags_col",
            facet_fields=[
                "properties.name.value",
                "properties.isbn_group.value.isbn",
                "properties.title.value",
            ],
            infix_fields=["properties.title.value"],
            array_fields=["properties.isbn_group.value.isbn"],
            sort_fields=["properties.name.value"],
        )

        assert fields == [
            {"name": ".*", "type": "auto"},
            {
                "name": "properties_name_value",
                "type": "string",
                "facet": True,
                "sort": True,
                "optional": True,
            },
            {
                "name": "properties_isbn_group_value_isbn",
                "type": "string[]",
                "facet": True,
                "optional": True,
            },
            {
                "name": "properties_title_value",
                "type": "string",
                "facet": True,
                "infix": True,
                "optional": True,
            },
        ]

    def test_group_fields_are_faceted_with_their_flags(self):
        fields = self._create(
            "group_col",
            facet_fields=["type"],
            group_fields=[
                "properties.name.value",
                "properties.isbn_group.value.isbn",
                "type",
            ],
            array_fields=["properties.isbn_group.value.isbn"],
            sort_fields=["properties.name.value"],
        )

        assert fields == [
            {"name": ".*", "type": "auto"},
            {"name": "type", "type": "auto", "facet": True},
            {
                "name": "properties_name_value",
                "type": "string",
                "facet": True,
                "sort": True,
                "optional": True,
            },
            {
                "name": "properties_isbn_group_value_isbn",
                "type": "string[]",
                "facet": True,
                "optional": True,
            },
        ]

    def test_skips_when_already_exists(self):
        mock_client = MagicMock()

        tc._ensured_collections.discard("existing_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection("existing_col")

        mock_client.collections.__getitem__.return_value.retrieve.assert_called_once()
        mock_client.collections.create.assert_not_called()

        tc._ensured_collections.discard("existing_col")

    def test_caches_after_ensure(self):
        mock_client = MagicMock()

        tc._ensured_collections.discard("cached_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection("cached_col")
            tc.ensure_collection("cached_col")

        # retrieve should only be called once (second call is cached)
        assert mock_client.collections.__getitem__.return_value.retrieve.call_count == 1

        tc._ensured_collections.discard("cached_col")

    def test_skips_when_no_client(self):
        tc._ensured_collections.discard("no_client_col")

        with patch.object(tc, "get_typesense_client", return_value=None):
            tc.ensure_collection("no_client_col")

        assert "no_client_col" not in tc._ensured_collections


def _make_search_result_with_facets(ids, found, facet_counts):
    return {
        "hits": [_make_hit(i) for i in ids],
        "found": found,
        "facet_counts": facet_counts,
    }


class TestSearchWithFacets:
    def test_facet_by_passed_to_search_params(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a"], 1
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name", facet_by="type,properties_name_value")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["facet_by"] == "type,properties_name_value"

    def test_no_facet_by_when_not_provided(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a"], 1
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "mars", "name")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "facet_by" not in params

    def test_facets_transformed_to_mongo_format(self):
        mock_client = MagicMock()
        typesense_facets = [
            {
                "field_name": "type",
                "counts": [
                    {"value": "work_word", "count": 42},
                    {"value": "person", "count": 15},
                ],
            },
            {
                "field_name": "properties_name_value",
                "counts": [
                    {"value": "alice", "count": 3},
                ],
            },
        ]
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result_with_facets(
            ["a", "b"], 2, typesense_facets
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search(
                "entities", "mars", "name", facet_by="type,properties_name_value"
            )

        assert result["facets"] == [
            {
                "type": [
                    {"_id": "work_word", "count": 42},
                    {"_id": "person", "count": 15},
                ]
            },
            {"properties_name_value": [{"_id": "alice", "count": 3}]},
        ]

    def test_facets_none_when_no_facet_by(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            ["a"], 1
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "mars", "name")

        assert "facets" not in result

    def test_facets_empty_when_no_facet_counts(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result_with_facets(
            ["a"], 1, []
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search("entities", "mars", "name", facet_by="type")

        assert result["facets"] == []


class TestPrepareDocumentWithFacetFields:
    def test_includes_facet_fields(self):
        entity = {
            "_id": "ent-1",
            "type": "work_word",
            "properties": {"ref_genre": {"value": "fiction"}},
        }
        result = prepare_document_for_typesense(
            entity,
            ["properties.name.value"],
            facet_fields=["properties.ref_genre.value"],
        )
        assert result["properties_ref_genre_value"] == "fiction"

    def test_facet_fields_default_empty(self):
        entity = {"_id": "ent-1", "type": "work_word"}
        result = prepare_document_for_typesense(entity, [])
        assert result == {"id": "ent-1", "_id": "ent-1", "type": "work_word"}

    def test_overlapping_search_and_facet_fields(self):
        entity = {
            "_id": "ent-1",
            "type": "work_word",
            "properties": {"name": {"value": "alice"}},
        }
        result = prepare_document_for_typesense(
            entity, ["properties.name.value"], facet_fields=["properties.name.value"]
        )
        assert result["properties_name_value"] == "alice"

    def test_missing_facet_field_excluded(self):
        entity = {"_id": "ent-1", "type": "work_word"}
        result = prepare_document_for_typesense(
            entity, [], facet_fields=["properties.ref_genre.value"]
        )
        assert "properties_ref_genre_value" not in result


class TestBuildNumTyposParam:
    def test_none_when_no_fields_configured(self):
        assert tc._build_num_typos_param("a,b", []) is None
        assert tc._build_num_typos_param("a,b", None) is None

    def test_zero_for_listed_fields_default_for_the_rest(self):
        query_by = "properties_isbn_group_value_isbn,properties_title_value"
        assert (
            tc._build_num_typos_param(query_by, ["properties.isbn_group.value.isbn"])
            == "0,2"
        )

    def test_none_when_no_query_field_is_listed(self):
        assert (
            tc._build_num_typos_param("properties_title_value", ["identifiers"]) is None
        )

    def test_every_query_field_listed(self):
        assert (
            tc._build_num_typos_param("identifiers,_id", ["identifiers", "_id"])
            == "0,0"
        )


def _search_params(mock_client, call_index=0):
    return mock_client.collections.__getitem__.return_value.documents.search.call_args_list[
        call_index
    ][0][0]


class TestSearchTypoAndTokenDropOptions:
    def _client(self, results):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.side_effect = results
        return mock_client

    def test_omits_options_when_not_configured(self):
        client = self._client([_make_search_result([], 0)])
        with patch.object(tc, "get_typesense_client", return_value=client):
            search("entities", "mars", "name")
        params = _search_params(client)
        assert "num_typos" not in params
        assert "drop_tokens_threshold" not in params
        assert "max_candidates" not in params

    def test_passes_num_typos_for_no_typo_fields(self):
        client = self._client([_make_search_result([], 0)])
        with patch.object(tc, "get_typesense_client", return_value=client):
            search(
                "entities",
                "9789000000000",
                "properties_isbn_group_value_isbn,properties_title_value",
                no_typo_fields=["properties.isbn_group.value.isbn"],
            )
        assert _search_params(client)["num_typos"] == "0,2"

    def test_passes_drop_tokens_threshold_even_when_zero(self):
        client = self._client([_make_search_result([], 0)])
        with patch.object(tc, "get_typesense_client", return_value=client):
            search("entities", "mars venus", "name", drop_tokens_threshold=0)
        assert _search_params(client)["drop_tokens_threshold"] == 0

    def test_passes_max_candidates(self):
        client = self._client([_make_search_result([], 0)])
        with patch.object(tc, "get_typesense_client", return_value=client):
            search("entities", "huid", "name,title", max_candidates=50)
        assert _search_params(client)["max_candidates"] == 50

    def test_retry_without_missing_field_keeps_max_candidates(self):
        client = self._client(
            [
                Exception("Could not find a field named `title` in the schema."),
                _make_search_result(["a"], 1),
            ]
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            search("entities", "huid", "name,title", max_candidates=50)
        assert _search_params(client, 1)["max_candidates"] == 50

    def test_retry_without_missing_field_realigns_num_typos(self):
        client = self._client(
            [
                Exception(
                    "Could not find a field named `properties_title_value` in the schema."
                ),
                _make_search_result(["a"], 1),
            ]
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            result = search(
                "entities",
                "9789000000000",
                "properties_isbn_group_value_isbn,properties_title_value",
                no_typo_fields=["properties.isbn_group.value.isbn"],
                drop_tokens_threshold=0,
            )
        assert result["ids"] == ["a"]
        retry = _search_params(client, 1)
        assert retry["query_by"] == "properties_isbn_group_value_isbn"
        assert retry["num_typos"] == "0"
        assert retry["drop_tokens_threshold"] == 0

    def test_search_all_ids_passes_options(self):
        client = self._client([_make_search_result(["a"], 1)])
        with patch.object(tc, "get_typesense_client", return_value=client):
            search_all_ids(
                "entities",
                "mars",
                "identifiers,name",
                no_typo_fields=["identifiers"],
                drop_tokens_threshold=0,
                max_candidates=50,
            )
        params = _search_params(client)
        assert params["num_typos"] == "0,2"
        assert params["drop_tokens_threshold"] == 0
        assert params["max_candidates"] == 50

    def test_search_all_ids_retry_realigns_num_typos(self):
        client = self._client(
            [
                Exception("Could not find a field named `name` in the schema."),
                _make_search_result(["a"], 1),
            ]
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            search_all_ids(
                "entities",
                "mars",
                "identifiers,name",
                no_typo_fields=["identifiers"],
                max_candidates=50,
            )
        retry = _search_params(client, 1)
        assert retry["query_by"] == "identifiers"
        assert retry["num_typos"] == "0"
        assert retry["max_candidates"] == 50


class TestGetCollectionFieldTypesRefresh:
    def _client(self, fields):
        client = MagicMock()
        client.collections.__getitem__.return_value.retrieve.return_value = {
            "fields": fields
        }
        return client

    def test_cached_value_is_reused(self):
        client = self._client([{"name": "a", "type": "string"}])
        tc._field_types_cache.pop("c", None)
        with patch.object(tc, "get_typesense_client", return_value=client):
            first = tc.get_collection_field_types("c")
            client.collections.__getitem__.return_value.retrieve.return_value = {
                "fields": [
                    {"name": "a", "type": "string"},
                    {"name": "b", "type": "string[]"},
                ]
            }
            second = tc.get_collection_field_types("c")
        assert first == second == {"a": "string"}

    def test_refresh_bypasses_cache(self):
        client = self._client([{"name": "a", "type": "string"}])
        tc._field_types_cache.pop("c", None)
        with patch.object(tc, "get_typesense_client", return_value=client):
            tc.get_collection_field_types("c")
            client.collections.__getitem__.return_value.retrieve.return_value = {
                "fields": [
                    {"name": "a", "type": "string"},
                    {"name": "b", "type": "string[]"},
                ]
            }
            refreshed = tc.get_collection_field_types("c", refresh=True)
            cached_after = tc.get_collection_field_types("c")
        assert refreshed == {"a": "string", "b": "string[]"}
        assert cached_after == refreshed


class TestResolveRelatedEntityIds:
    """Relation matching resolves a token to the related entities' identifiers.

    The search is typo-tolerant (it goes through ``q``), which is what keeps
    fuzzy matching alive even though the relation filter itself is exact.
    """

    def _client_returning(self, found, hits):
        client = MagicMock()
        client.collections.__getitem__.return_value.documents.search.return_value = {
            "found": found,
            "hits": hits,
        }
        return client

    def test_returns_the_identifiers_of_matching_entities(self):
        client = self._client_returning(
            2,
            [
                {"document": {"identifiers": ["uuid-1", "PERS-1"]}},
                {"document": {"identifiers": ["uuid-2", "PERS-2"]}},
            ],
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            ids = tc.resolve_related_entity_ids(
                "entities", "rowling", "properties_name_value", ["person"]
            )

        assert ids == ["uuid-1", "PERS-1", "uuid-2", "PERS-2"]

    def test_deduplicates_identifiers(self):
        client = self._client_returning(
            2,
            [
                {"document": {"identifiers": ["uuid-1"]}},
                {"document": {"identifiers": ["uuid-1"]}},
            ],
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert tc.resolve_related_entity_ids(
                "entities", "x", "properties_name_value", ["person"]
            ) == ["uuid-1"]

    def test_a_token_matching_too_many_entities_is_undiscriminating(self):
        # 'de' matches tens of thousands of related entities. None is distinct from
        # an empty list: the caller drops the token from the query instead of
        # narrowing it to the entity's own metadata.
        client = self._client_returning(5000, [])
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert (
                tc.resolve_related_entity_ids(
                    "entities", "de", "properties_name_value", ["person"], cap=500
                )
                is None
            )

    def test_a_token_matching_no_entity_returns_an_empty_list(self):
        # A rare word still deserves a text-only clause, so it must not be
        # reported as undiscriminating.
        client = self._client_returning(0, [])
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert (
                tc.resolve_related_entity_ids(
                    "entities", "zzznotexist", "properties_name_value", ["person"]
                )
                == []
            )

    def test_filters_positively_on_the_related_entity_types(self):
        # A negative type filter measured 7.5x slower than a positive one.
        client = self._client_returning(0, [])
        with patch.object(tc, "get_typesense_client", return_value=client):
            tc.resolve_related_entity_ids(
                "entities", "x", "properties_name_value", ["person", "genre"]
            )

        params = client.collections.__getitem__.return_value.documents.search.call_args[
            0
        ][0]
        assert params["filter_by"] == "type:[person,genre]"
        assert params["q"] == "x"

    def test_returns_nothing_when_typesense_is_unavailable(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert (
                tc.resolve_related_entity_ids(
                    "entities", "x", "properties_name_value", ["person"]
                )
                == []
            )

    def test_a_failing_search_never_breaks_the_query(self):
        client = MagicMock()
        client.collections.__getitem__.return_value.documents.search.side_effect = (
            Exception("boom")
        )
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert (
                tc.resolve_related_entity_ids(
                    "entities", "x", "properties_name_value", ["person"]
                )
                == []
            )


class TestMultiSearchOne:
    """Relation filters exceed the 4000-char GET limit, so they go over POST."""

    def test_sends_the_collection_inside_the_search_body(self):
        client = MagicMock()
        client.multi_search.perform.return_value = {"results": [{"found": 3}]}
        with patch.object(tc, "get_typesense_client", return_value=client):
            result = tc.multi_search_one("entities", {"q": "*", "filter_by": "a:`b`"})

        body = client.multi_search.perform.call_args[0][0]
        assert body["searches"][0]["collection"] == "entities"
        assert body["searches"][0]["filter_by"] == "a:`b`"
        assert result == {"found": 3}

    def test_returns_none_when_typesense_is_unavailable(self):
        with patch.object(tc, "get_typesense_client", return_value=None):
            assert tc.multi_search_one("entities", {"q": "*"}) is None

    def test_an_error_in_the_result_returns_none(self):
        client = MagicMock()
        client.multi_search.perform.return_value = {
            "results": [{"error": "`filter_by` has too many operations."}]
        }
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert tc.multi_search_one("entities", {"q": "*"}) is None


class TestMultiSearchAllIds:
    """A relation-aware search combined with other active filters needs every
    matching id, not one page of them."""

    def test_pages_until_every_id_is_collected(self):
        pages = [
            {
                "found": 3,
                "hits": [{"document": {"_id": "a"}}, {"document": {"_id": "b"}}],
            },
            {"found": 3, "hits": [{"document": {"_id": "c"}}]},
        ]
        with patch.object(tc, "multi_search_one", side_effect=pages) as one:
            result = tc.multi_search_all_ids("entities", {"q": "*"}, per_page=2)

        assert result == {"ids": ["a", "b", "c"], "count": 3}
        assert one.call_args_list[0][0][1]["page"] == 1
        assert one.call_args_list[1][0][1]["page"] == 2

    def test_stops_at_the_cap_instead_of_paging_forever(self):
        page = {"found": 10000, "hits": [{"document": {"_id": "a"}}]}
        with patch.object(tc, "multi_search_one", return_value=page):
            result = tc.multi_search_all_ids(
                "entities", {"q": "*"}, per_page=1, max_ids=3
            )

        assert len(result["ids"]) == 3

    def test_a_rejected_query_returns_none(self):
        with patch.object(tc, "multi_search_one", return_value=None):
            assert tc.multi_search_all_ids("entities", {"q": "*"}) is None

    def test_no_hits_yields_an_empty_result(self):
        with patch.object(
            tc, "multi_search_one", return_value={"found": 0, "hits": []}
        ):
            assert tc.multi_search_all_ids("entities", {"q": "*"}) == {
                "ids": [],
                "count": 0,
            }


class TestResolveRelatedEntityIdsPaging:
    """The cap bounds how many related entities may match, not how many are
    read. Reading only the first page silently drops related entities beyond it, so
    a token whose entity sits on page two stops matching.
    """

    def _client_paging(self, found, pages):
        client = MagicMock()
        client.collections.__getitem__.return_value.documents.search.side_effect = [
            {"found": found, "hits": [{"document": {"identifiers": [i]}} for i in page]}
            for page in pages
        ]
        return client

    def test_pages_until_every_match_is_read(self):
        client = self._client_paging(3, [["a", "b"], ["c"]])
        with patch.object(tc, "get_typesense_client", return_value=client):
            ids = tc.resolve_related_entity_ids(
                "entities",
                "charlotte",
                "properties_name_value",
                ["person"],
                cap=1000,
                per_page=2,
            )

        assert ids == ["a", "b", "c"]

    def test_requests_consecutive_pages(self):
        client = self._client_paging(3, [["a", "b"], ["c"]])
        with patch.object(tc, "get_typesense_client", return_value=client):
            tc.resolve_related_entity_ids(
                "entities",
                "charlotte",
                "properties_name_value",
                ["person"],
                cap=1000,
                per_page=2,
            )

        calls = (
            client.collections.__getitem__.return_value.documents.search.call_args_list
        )
        assert [c[0][0]["page"] for c in calls] == [1, 2]

    def test_paging_is_bounded_by_the_cap(self):
        # The cap is a bail-out, not a read limit: a token over it resolves to
        # nothing, so paging can never run past cap/per_page requests.
        client = self._client_paging(6, [["a", "b"], ["c", "d"], ["e", "f"]])
        with patch.object(tc, "get_typesense_client", return_value=client):
            ids = tc.resolve_related_entity_ids(
                "entities",
                "charlotte",
                "properties_name_value",
                ["person"],
                cap=6,
                per_page=2,
            )

        assert ids == ["a", "b", "c", "d", "e", "f"]
        assert (
            client.collections.__getitem__.return_value.documents.search.call_count == 3
        )

    def test_a_token_over_the_cap_is_undiscriminating(self):
        client = self._client_paging(5000, [[]])
        with patch.object(tc, "get_typesense_client", return_value=client):
            assert (
                tc.resolve_related_entity_ids(
                    "entities", "de", "properties_name_value", ["person"], cap=1000
                )
                is None
            )

    def test_a_single_page_of_results_needs_one_request(self):
        client = self._client_paging(2, [["a", "b"]])
        with patch.object(tc, "get_typesense_client", return_value=client):
            ids = tc.resolve_related_entity_ids(
                "entities",
                "shoesmith",
                "properties_name_value",
                ["person"],
                cap=1000,
                per_page=250,
            )

        assert ids == ["a", "b"]
        assert (
            client.collections.__getitem__.return_value.documents.search.call_count == 1
        )


class TestSortFields:
    def test_search_passes_sort_by(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search(
                "entities",
                "*",
                "",
                sort_by="properties_original_headtitle_value:asc",
            )

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert params["sort_by"] == "properties_original_headtitle_value:asc"

    def test_search_omits_sort_by_when_none(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.documents.search.return_value = _make_search_result(
            [], 0
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            search("entities", "*", "")

        params = (
            mock_client.collections.__getitem__.return_value.documents.search.call_args[
                0
            ][0]
        )
        assert "sort_by" not in params

    def test_unsortable_field_returns_none_without_retrying(self):
        mock_client = MagicMock()
        search_mock = mock_client.collections.__getitem__.return_value.documents.search
        search_mock.side_effect = Exception(
            "Could not find a field named `properties_title_value` in the schema for sorting."
        )

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            result = search(
                "entities",
                "*",
                "type",
                sort_by="properties_title_value:asc",
            )

        assert result is None
        assert search_mock.call_count == 1

    def test_prepare_document_indexes_sort_fields(self):
        entity = {
            "_id": "ent-1",
            "type": "comment",
            "properties": {"last_activity_at": {"value": "2026-10-13 09:00:00"}},
        }
        result = prepare_document_for_typesense(
            entity, [], sort_fields=["properties.last_activity_at.value"]
        )
        assert result["properties_last_activity_at_value"] == "2026-10-13 09:00:00"

    def test_ensure_collection_declares_sort_fields(self):
        mock_client = MagicMock()
        mock_client.collections.__getitem__.return_value.retrieve.side_effect = (
            Exception("404")
        )

        tc._ensured_collections.discard("sort_col")

        with patch.object(tc, "get_typesense_client", return_value=mock_client):
            tc.ensure_collection(
                "sort_col",
                facet_fields=["type"],
                sort_fields=["type", "audit.updated.at"],
            )

        mock_client.collections.create.assert_called_once_with(
            {
                "name": "sort_col",
                "fields": [
                    {"name": ".*", "type": "auto"},
                    {
                        "name": "type",
                        "type": "string",
                        "facet": True,
                        "sort": True,
                        "optional": True,
                    },
                    {
                        "name": "audit_updated_at",
                        "type": "string",
                        "sort": True,
                        "optional": True,
                    },
                ],
            }
        )

        tc._ensured_collections.discard("sort_col")


class TestGetTypesenseClient:
    def _get_client(self, settings):
        with (
            patch.object(tc, "config", settings),
            patch.object(tc, "_client", None),
            patch.object(tc, "_initialized", False),
            patch("typesense.Client") as client_cls,
        ):
            client = tc.get_typesense_client()
        return client, client_cls

    def test_builds_client_from_config(self):
        client, client_cls = self._get_client(
            {
                "TYPESENSE_API_KEY": "key",
                "TYPESENSE_SERVER_HOST": "typesense",
                "TYPESENSE_SERVER_PORT": "8108",
                "TYPESENSE_CONNECTION_TIMEOUT_SECONDS": 5,
            }
        )

        assert client is client_cls.return_value
        client_cls.assert_called_once_with(
            {
                "api_key": "key",
                "nodes": [{"host": "typesense", "port": "8108", "protocol": "http"}],
                "connection_timeout_seconds": 5,
            }
        )

    def test_uses_https_for_non_default_port(self):
        _, client_cls = self._get_client(
            {
                "TYPESENSE_API_KEY": "key",
                "TYPESENSE_SERVER_HOST": "search.example.org",
                "TYPESENSE_SERVER_PORT": "443",
                "TYPESENSE_CONNECTION_TIMEOUT_SECONDS": 5,
            }
        )

        node = client_cls.call_args.args[0]["nodes"][0]
        assert node == {
            "host": "search.example.org",
            "port": "443",
            "protocol": "https",
        }

    def test_returns_none_without_api_key(self):
        client, client_cls = self._get_client({"TYPESENSE_API_KEY": None})

        assert client is None
        client_cls.assert_not_called()
