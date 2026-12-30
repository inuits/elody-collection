import re
import threading
from time import sleep

from config_access import config
from logging_elody.log import log

_client = None
_initialized = False
_ensured_collections = set()
_field_types_cache = {}
_lock = threading.Lock()


GET_FILTER_MAX_CHARS = 1500


def get_typesense_client():
    global _client, _initialized
    if _initialized:
        return _client

    with _lock:
        if _initialized:
            return _client

        _initialized = True
        api_key = config["TYPESENSE_API_KEY"]
        if not api_key:
            return None

        try:
            import typesense

            port = config["TYPESENSE_SERVER_PORT"]
            _client = typesense.Client(
                {
                    "api_key": api_key,
                    "nodes": [
                        {
                            "host": config["TYPESENSE_SERVER_HOST"],
                            "port": config["TYPESENSE_SERVER_PORT"],
                            "protocol": "http" if port == "8108" else "https",
                        }
                    ],
                    "connection_timeout_seconds": int(
                        config["TYPESENSE_CONNECTION_TIMEOUT_SECONDS"]
                    ),
                }
            )
        except Exception as e:
            log.warning(f"Failed to initialize Typesense client: {e}")
            _client = None

    return _client


def ensure_collection(
    collection,
    facet_fields=None,
    infix_fields=None,
    array_fields=None,
    sort_fields=None,
    group_fields=None,
):
    """Ensure a Typesense collection exists with auto schema detection."""
    if collection in _ensured_collections:
        return
    client = get_typesense_client()
    if not client:
        return

    with _lock:
        if collection in _ensured_collections:
            return
        try:
            client.collections[collection].retrieve()
        except Exception:
            try:
                fields = [{"name": ".*", "type": "auto"}]
                flat_infix = {
                    field_path.replace(".", "_") for field_path in infix_fields or []
                }
                flat_array = [
                    field_path.replace(".", "_") for field_path in array_fields or []
                ]
                flat_sort = {
                    field_path.replace(".", "_") for field_path in sort_fields or []
                } - set(flat_array)
                flat_facet = set()
                for field_path in [*(facet_fields or []), *(group_fields or [])]:
                    flat_key = field_path.replace(".", "_")
                    if flat_key in flat_facet:
                        continue
                    flat_facet.add(flat_key)
                    if not (
                        flat_key in flat_sort
                        or flat_key in flat_array
                        or flat_key in flat_infix
                    ):
                        fields.append({"name": flat_key, "type": "auto", "facet": True})
                        continue
                    field = {
                        "name": flat_key,
                        "type": "string[]" if flat_key in flat_array else "string",
                        "facet": True,
                    }
                    if flat_key in flat_sort:
                        field["sort"] = True
                    if flat_key in flat_infix:
                        field["infix"] = True
                    field["optional"] = True
                    fields.append(field)
                for flat_key in flat_infix:
                    if flat_key not in flat_facet:
                        field = {
                            "name": flat_key,
                            "type": "string[]" if flat_key in flat_array else "string",
                            "infix": True,
                            "optional": True,
                        }
                        if flat_key in flat_sort:
                            field["sort"] = True
                        fields.append(field)
                for flat_key in dict.fromkeys(
                    field_path.replace(".", "_") for field_path in sort_fields or []
                ):
                    if (
                        flat_key in flat_sort
                        and flat_key not in flat_facet
                        and flat_key not in flat_infix
                    ):
                        fields.append(
                            {
                                "name": flat_key,
                                "type": "string",
                                "sort": True,
                                "optional": True,
                            }
                        )
                for flat_key in dict.fromkeys(flat_array):
                    if flat_key not in flat_facet and flat_key not in flat_infix:
                        fields.append(
                            {"name": flat_key, "type": "string[]", "optional": True}
                        )
                client.collections.create(
                    {
                        "name": collection,
                        "fields": fields,
                    }
                )
                _field_types_cache.pop(collection, None)
                log.info(
                    f"Created Typesense collection '{collection}' with auto schema"
                )
            except Exception as e:
                log.warning(
                    f"Failed to create Typesense collection '{collection}': {e}"
                )
                return
        _ensured_collections.add(collection)


def _transform_facets(facet_counts):
    """Transform Typesense facet_counts into MongoDB-style facet format."""
    result = []
    for facet in facet_counts:
        field = facet["field_name"]
        entries = [{"_id": c["value"], "count": c["count"]} for c in facet["counts"]]
        result.append({field: entries})
    return result


def _group_has_value(group_key) -> bool:
    if not group_key:
        return False
    values = group_key if isinstance(group_key, list) else [group_key]
    return any(value is not None and str(value).strip() != "" for value in values)


def _group_label(group_key):
    label = group_key[0] if isinstance(group_key, list) else group_key
    return tuple(label) if isinstance(label, list) else label


def _ids_from_grouped_hits(result, seen_labels=None) -> tuple[list, int]:
    ids, skipped = [], 0
    seen_labels = set() if seen_labels is None else seen_labels
    for group in result.get("grouped_hits", []):
        hits = group.get("hits") or []
        group_key = group.get("group_key")
        if not hits or not _group_has_value(group_key):
            skipped += 1
            continue
        label = _group_label(group_key)
        if label in seen_labels:
            skipped += 1
            continue
        seen_labels.add(label)
        ids.append(hits[0]["document"]["_id"])
    return ids, skipped


_MARK_OPEN = "<mark>"
_MARK_CLOSE = "</mark>"
_SNIPPET_CONTEXT_CHARS = 60


def _narrow_mark(text, query):
    """Narrow each ``<mark>token</mark>`` block to just the query substring.

    Typesense infix matching wraps the *entire* token that contains the query
    substring (e.g. query ``bnt`` → ``<mark>erbntay</mark>``).  This helper
    rewrites every such block to ``prefix<mark>match</mark>suffix`` using the
    original casing of the token, matching case-insensitively on the first
    occurrence of the first found query term inside that block.

    If the wrapped content already equals the term (exact/prefix match), or if
    the term is not found inside the token, the block is left unchanged.
    Returns ``text`` unchanged when ``query`` is falsy or ``"*"``.
    """
    if not query or query == "*":
        return text
    terms = [t for t in query.split() if t]
    if not terms:
        return text

    out = []
    pos = 0
    while True:
        start = text.find(_MARK_OPEN, pos)
        if start == -1:
            out.append(text[pos:])
            break
        end = text.find(_MARK_CLOSE, start)
        if end == -1:
            out.append(text[pos:])
            break
        out.append(text[pos:start])
        token = text[start + len(_MARK_OPEN) : end]
        token_lower = token.lower()

        narrowed = False
        for term in terms:
            term_lower = term.lower()
            idx = token_lower.find(term_lower)
            if idx != -1 and len(token) > len(term):
                prefix = token[:idx]
                match = token[idx : idx + len(term)]
                suffix = token[idx + len(term) :]
                out.append(prefix + _MARK_OPEN + match + _MARK_CLOSE + suffix)
                narrowed = True
                break
        if not narrowed:
            out.append(_MARK_OPEN + token + _MARK_CLOSE)

        pos = end + len(_MARK_CLOSE)

    return "".join(out)


def _center_on_mark(text, query=None):
    """Clamp ``text`` to a short window centered on the first <mark> block.

    1. Extract only the line(s) containing a <mark> tag (split on newline).
    2. Narrow each <mark> block to just the query substring (infix narrowing).
    3. Within that line, keep at most ``_SNIPPET_CONTEXT_CHARS`` characters of
       plain text on each side of the mark block, prepending / appending ``...``
       when content was trimmed.

    This guarantees the output shape is ``...<mark>match</mark>...`` regardless
    of whether Typesense returned a windowed snippet or the full field value
    (which it does when the field is below its ``snippet_threshold``).
    """
    mark_lines = [line for line in text.split("\n") if _MARK_OPEN in line]
    if not mark_lines:
        return text
    line = "\n".join(mark_lines)

    if query:
        line = _narrow_mark(line, query)

    first_mark = line.index(_MARK_OPEN)
    last_mark_end = line.rindex(_MARK_CLOSE) + len(_MARK_CLOSE)

    before = line[:first_mark]
    after = line[last_mark_end:]
    mark_block = line[first_mark:last_mark_end]

    if len(before) > _SNIPPET_CONTEXT_CHARS:
        before = "..." + before[-_SNIPPET_CONTEXT_CHARS:]
    if len(after) > _SNIPPET_CONTEXT_CHARS:
        after = after[:_SNIPPET_CONTEXT_CHARS] + "..."

    return before + mark_block + after


def _snippet_highlights(hit, query=None):
    """Reduce a Typesense hit's highlight map to centered snippet-only entries.

    For each matched field, takes the ``snippet`` Typesense returns (which may be
    the entire field value when the field is below Typesense's snippet_threshold),
    extracts only the line(s) containing the ``<mark>`` match, narrows the mark
    to the query substring for infix hits, and clamps to a short context window
    around it. Fields with no usable text are excluded.
    """
    result = {}
    for field, data in hit.get("highlight", {}).items():
        if not isinstance(data, dict):
            continue
        text = data.get("snippet") or data.get("value", "")
        if text:
            result[field] = {"snippet": _center_on_mark(text, query)}
    return result


def _build_infix_param(query_by, infix_fields):
    """Build the per-field ``infix`` list aligned to ``query_by``.

    Returns a comma-joined string where each position matches the corresponding
    field in ``query_by``: ``"always"`` for infix-enabled fields, ``"off"`` for
    the rest. Returns ``None`` when no field requires infix so the param is
    omitted entirely for callers without infix configured.
    """
    if not infix_fields:
        return None
    flat_infix = {f.replace(".", "_") for f in infix_fields}
    parts = [
        "always" if field in flat_infix else "off" for field in query_by.split(",")
    ]
    return ",".join(parts) if any(p == "always" for p in parts) else None


TYPESENSE_DEFAULT_NUM_TYPOS = 2


def _build_num_typos_param(query_by, no_typo_fields):
    """Build the per-field ``num_typos`` list aligned to ``query_by``.

    Identifier-like fields (ISBN, EAN, entity ids, ...) must never fuzzy-match:
    a zero-hit ISBN search would otherwise return the "nearest" ISBN. Returns
    ``"0"`` for fields in ``no_typo_fields`` and the Typesense default for the
    rest, or ``None`` when no query field is affected so the param is omitted.
    """
    if not no_typo_fields:
        return None
    flat_no_typo = {f.replace(".", "_") for f in no_typo_fields}
    parts = [
        "0" if field in flat_no_typo else str(TYPESENSE_DEFAULT_NUM_TYPOS)
        for field in query_by.split(",")
    ]
    return ",".join(parts) if "0" in parts else None


def _apply_search_options(
    search_params, query_by, no_typo_fields, drop_tokens_threshold, max_candidates=None
):
    """Add the optional typo / token-drop / candidate tuning to ``search_params`` in place."""
    num_typos = _build_num_typos_param(query_by, no_typo_fields)
    if num_typos:
        search_params["num_typos"] = num_typos
    if drop_tokens_threshold is not None:
        search_params["drop_tokens_threshold"] = drop_tokens_threshold
    if max_candidates is not None:
        search_params["max_candidates"] = max_candidates


def _perform_search(client, collection, search_params):
    """GET rejects queries over 4000 characters, so a long filter goes as POST."""
    if len(search_params.get("filter_by") or "") <= GET_FILTER_MAX_CHARS:
        return client.collections[collection].documents.search(search_params)
    response = client.multi_search.perform(
        {"searches": [{**search_params, "collection": collection}]}, {}
    )
    result = response["results"][0]
    if result.get("error"):
        raise RuntimeError(result["error"])
    return result


def search(
    collection,
    query,
    query_by,
    filter_by=None,
    per_page=250,
    page=1,
    offset=None,
    facet_by=None,
    group_by=None,
    infix_fields=None,
    no_typo_fields=None,
    drop_tokens_threshold=None,
    max_candidates=None,
    sort_by=None,
):
    client = get_typesense_client()
    if not client:
        return None

    try:
        search_params = {
            "q": query,
            "per_page": per_page,
        }
        if sort_by:
            search_params["sort_by"] = sort_by
        if query_by:
            search_params["query_by"] = query_by
        if query != "*":
            search_params["highlight_fields"] = query_by
        infix_param = _build_infix_param(query_by, infix_fields)
        if infix_param:
            search_params["infix"] = infix_param
        _apply_search_options(
            search_params,
            query_by,
            no_typo_fields,
            drop_tokens_threshold,
            max_candidates,
        )
        if offset is not None:
            search_params["offset"] = offset
        else:
            search_params["page"] = page
        if filter_by:
            search_params["filter_by"] = filter_by
        if facet_by:
            search_params["facet_by"] = facet_by
        if group_by:
            search_params["group_by"] = group_by
            search_params["group_limit"] = 1

        result = _perform_search(client, collection, search_params)
        skipped_groups = 0
        if group_by and "grouped_hits" in result:
            ids, skipped_groups = _ids_from_grouped_hits(result)
            highlights = {}
        else:
            ids = [hit["document"]["_id"] for hit in result["hits"]]
            highlights = {
                hit["document"]["_id"]: _snippet_highlights(hit, query)
                for hit in result["hits"]
            }
        response = {
            "ids": ids,
            "count": max(0, result["found"] - skipped_groups),
            "highlights": highlights,
        }
        if facet_by:
            response["facets"] = _transform_facets(result.get("facet_counts", []))
        return response
    except Exception as e:
        if "Could not find a field named" in str(e) and query_by:
            missing = str(e).split("`")[1] if "`" in str(e) else ""
            filtered = ",".join(f for f in query_by.split(",") if f != missing)
            if filtered and filtered != query_by:
                log.warning(
                    f"Retrying Typesense search without missing field '{missing}'"
                )
                return search(
                    collection,
                    query,
                    filtered,
                    filter_by,
                    per_page,
                    page,
                    offset,
                    facet_by,
                    group_by,
                    infix_fields=infix_fields,
                    no_typo_fields=no_typo_fields,
                    drop_tokens_threshold=drop_tokens_threshold,
                    max_candidates=max_candidates,
                    sort_by=sort_by,
                )
        log.warning(f"Typesense search failed, falling back to MongoDB: {e}")
        return None


def search_all_ids(
    collection,
    query,
    query_by,
    filter_by=None,
    group_by=None,
    infix_fields=None,
    no_typo_fields=None,
    drop_tokens_threshold=None,
    max_candidates=None,
    max_ids=None,
):
    """Fetch all matching IDs from Typesense by paginating through results."""
    client = get_typesense_client()
    if not client:
        return None

    try:
        all_ids = []
        all_highlights = {}
        page = 1
        per_page = 250
        total = None
        seen = 0
        skipped_groups = 0
        seen_labels = set()
        infix_param = _build_infix_param(query_by, infix_fields)

        while True:
            search_params = {
                "q": query,
                "per_page": per_page,
                "page": page,
            }
            if query_by:
                search_params["query_by"] = query_by
            if query != "*":
                search_params["highlight_fields"] = query_by
            if infix_param:
                search_params["infix"] = infix_param
            _apply_search_options(
                search_params,
                query_by,
                no_typo_fields,
                drop_tokens_threshold,
                max_candidates,
            )
            if filter_by:
                search_params["filter_by"] = filter_by
            if group_by:
                search_params["group_by"] = group_by
                search_params["group_limit"] = 1

            result = _perform_search(client, collection, search_params)
            if total is None:
                total = result["found"]
                if max_ids is not None and total > max_ids:
                    return {"ids": [], "count": total, "highlights": {}}

            if group_by and "grouped_hits" in result:
                ids, skipped = _ids_from_grouped_hits(result, seen_labels)
                skipped_groups += skipped
                page_size = len(result["grouped_hits"])
            else:
                ids = [hit["document"]["_id"] for hit in result["hits"]]
                all_highlights.update(
                    {
                        hit["document"]["_id"]: _snippet_highlights(hit, query)
                        for hit in result["hits"]
                    }
                )
                page_size = len(ids)
            all_ids.extend(ids)
            seen += page_size

            if seen >= total or page_size < per_page:
                break
            page += 1

        return {
            "ids": all_ids,
            "count": max(0, total - skipped_groups),
            "highlights": all_highlights,
        }
    except Exception as e:
        if "Could not find a field named" in str(e) and query_by:
            missing = str(e).split("`")[1] if "`" in str(e) else ""
            filtered = ",".join(f for f in query_by.split(",") if f != missing)
            if filtered and filtered != query_by:
                log.warning(
                    f"Retrying search_all_ids without missing field '{missing}'"
                )
                return search_all_ids(
                    collection,
                    query,
                    filtered,
                    filter_by,
                    group_by,
                    infix_fields=infix_fields,
                    no_typo_fields=no_typo_fields,
                    drop_tokens_threshold=drop_tokens_threshold,
                    max_candidates=max_candidates,
                    max_ids=max_ids,
                )
        log.warning(f"Typesense search_all_ids failed, falling back to MongoDB: {e}")
        return None


def group_values(collection, field, filter_by=None, max_groups=250):
    """Return [(value, representative_id), ...] for a faceted field, or None.

    Populates filter dropdowns: a group_by search returns one representative
    document id per distinct value of the field, in one Typesense call. The id
    lets the caller hydrate the representative document by _id (indexed) instead
    of querying Mongo by the (unindexed) field value. Requires a facet field.
    """
    client = get_typesense_client()
    if not client:
        return None
    try:
        params = {
            "q": "*",
            "query_by": "type",
            "per_page": max_groups,
            "group_by": field,
            "group_limit": 1,
        }
        if filter_by:
            params["filter_by"] = filter_by
        result = client.collections[collection].documents.search(params)
        pairs = []
        for group in result.get("grouped_hits", []):
            keys = group.get("group_key") or []
            hits = group.get("hits") or []
            if hits and _group_has_value(keys):
                pairs.append((keys[0], hits[0]["document"]["_id"]))
        return pairs
    except Exception as e:
        log.warning(f"Typesense group_by on '{field}' failed: {e}")
        return None


def build_type_filter(type_values):
    """Build Typesense filter_by string for type values."""
    if not type_values:
        return None
    if len(type_values) == 1:
        return f"type:={type_values[0]}"
    return f"type:[{','.join(type_values)}]"


def _quote_ts_value(value):
    """Quote a single Typesense filter_by value using backticks when needed."""
    s = value if isinstance(value, str) else str(value)
    needs_quote = any(c in s for c in (" ", ",", "(", ")", "[", "]", "`", "&", ":"))
    if needs_quote:
        return "`" + s.replace("`", "\\`") + "`"
    return s


def build_filter_by(type_values, exact_match_filters=None):
    """Build combined filter_by for type filter + exact-match field filters.

    exact_match_filters is a list of (flat_key, value_or_list) tuples. flat_key
    may be a single field (str) or a list of fields. A list expresses an OR
    across those fields for the same value(s), e.g. matching a title against
    both `properties_name_value` and `properties_title_value`.
    """
    parts = []
    type_clause = build_type_filter(type_values)
    if type_clause:
        parts.append(type_clause)
    for flat_key, values in exact_match_filters or []:
        if isinstance(values, list):
            values = [v for v in values if v not in (None, "")]
            if not values:
                continue
            quoted = [_quote_ts_value(v) for v in values]
            value_clause = quoted[0] if len(quoted) == 1 else f"[{','.join(quoted)}]"
        elif values not in (None, ""):
            value_clause = _quote_ts_value(values)
        else:
            continue
        keys = flat_key if isinstance(flat_key, list) else [flat_key]
        key_clauses = [f"{k}:={value_clause}" for k in keys]
        if len(key_clauses) == 1:
            parts.append(key_clauses[0])
        else:
            parts.append("(" + " || ".join(key_clauses) + ")")
    return " && ".join(parts) if parts else None


def upsert_document(collection, doc, max_attempts=10):
    """Upsert a document into Typesense, retrying transient failures.

    Returns True on success, False otherwise. A bounded retry with backoff
    smooths over transient hiccups (e.g. short connection timeouts); when all
    attempts fail the failure is logged at ERROR level (not silently swallowed)
    so the missed index is visible and recoverable instead of lost.
    """
    client = get_typesense_client()
    if not client:
        return False

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            ensure_collection(collection)
            client.collections[collection].documents.upsert(doc)
            return True
        except Exception as e:
            last_error = e
            if attempt < max_attempts:
                sleep(min(0.5 * 2 ** (attempt - 1), 2))
    log.error(
        f"Typesense upsert failed for doc {doc.get('id')} in '{collection}' "
        f"after {max_attempts} attempts: {last_error}"
    )
    return False


def delete_document(collection, doc_id, max_attempts=3):
    """Delete a document from Typesense, retrying transient failures.

    Returns True on success, False otherwise. A document that is already absent
    counts as success (delete is idempotent — the desired end state is reached).
    When all attempts fail the failure is logged at ERROR level so the stale
    document is visible and recoverable instead of silently lingering.
    """
    client = get_typesense_client()
    if not client:
        return False

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            client.collections[collection].documents[doc_id].delete()
            return True
        except Exception as e:
            if type(e).__name__ == "ObjectNotFound":
                return True
            last_error = e
            if attempt < max_attempts:
                sleep(min(0.5 * 2 ** (attempt - 1), 2))
    log.error(
        f"Typesense delete failed for doc {doc_id} in '{collection}' "
        f"after {max_attempts} attempts: {last_error}"
    )
    return False


def get_nested_value(obj, path):
    keys = path.split(".") if isinstance(path, str) else list(path)
    return _descend(obj, keys)


def _descend(obj, keys):
    if not keys:
        return obj
    if obj is None:
        return None
    if isinstance(obj, dict):
        return _descend(obj.get(keys[0]), keys[1:])
    if isinstance(obj, list):
        collected = []
        for item in obj:
            v = _descend(item, keys)
            if v is None:
                continue
            if isinstance(v, list):
                collected.extend(x for x in v if x is not None)
            else:
                collected.append(v)
        if not collected:
            return None
        # A single value is unwrapped so list-wrapped scalar properties keep
        # indexing into scalar-typed Typesense fields; only genuinely
        # multi-valued fields (e.g. multiple ISBNs) yield a list.
        return collected[0] if len(collected) == 1 else collected
    return None


def get_collection_field_types(collection, refresh=False):
    """Return ``{flat_field_name: type}`` for the concretely-typed fields of a
    Typesense collection.

    ``refresh=True`` bypasses the cache: an ``auto`` schema locks field types as
    documents arrive, so a bulk indexer that hits a cardinality conflict needs
    the types the collection has settled on *since* the run started.

    Wildcard (``.*``) and ``auto`` fields are omitted: they impose no cardinality
    constraint, so values for them never need coercion. Cached per collection and
    invalidated when the collection is (re)created in :func:`ensure_collection`.
    Returns an empty dict when Typesense is unavailable or the collection does not
    exist yet, in which case callers leave values untouched.
    """
    if not refresh and collection in _field_types_cache:
        return _field_types_cache[collection]
    client = get_typesense_client()
    if not client:
        return {}
    try:
        schema = client.collections[collection].retrieve()
    except Exception:
        return {}
    field_types = {
        field["name"]: field["type"]
        for field in schema.get("fields", [])
        if field.get("name")
        and field["name"] != ".*"
        and field.get("type") not in (None, "auto")
    }
    with _lock:
        _field_types_cache[collection] = field_types
    return field_types


def _strip_tags(value):
    """Recursively strip HTML/XML tags from string values before Typesense indexing.

    - ``str``: replaces ``<br>`` / ``<br/>`` / ``<br />`` variants with a newline,
      then removes all remaining ``<...>`` markup, then collapses non-newline
      whitespace runs on each line and strips leading/trailing whitespace.
    - ``list``: applies stripping to each element recursively.
    - Anything else: returned unchanged.
    """
    if isinstance(value, list):
        return [_strip_tags(v) for v in value]
    if isinstance(value, str):
        with_newlines = re.sub(r"<br\s*/?>", "\n", value, flags=re.IGNORECASE)
        stripped = re.sub(r"<[^>]*>", "", with_newlines)
        lines = [re.sub(r"[ \t]+", " ", line).strip() for line in stripped.split("\n")]
        return "\n".join(lines).strip()
    return value


def _coerce_value_to_field_type(value, field_type):
    """Coerce ``value`` to match an existing Typesense field's cardinality.

    Typesense locks a field's type from the first value indexed into it. A field
    that is scalar for one entity type (e.g. ``properties.code.value`` is a single
    string on works/manifestations) but multi-valued for another (a list on zizo)
    would otherwise be rejected, failing the *whole* document. Collapsing arrays
    into a scalar field (single element unwrapped, multiple joined) and wrapping
    scalars into an array field keeps every document indexable regardless of which
    entity type set the field's type first.
    """
    if field_type.endswith("[]"):
        if isinstance(value, list):
            return [v if isinstance(v, str) else str(v) for v in value]
        return [value if isinstance(value, str) else str(value)]
    if isinstance(value, list):
        parts = [v if isinstance(v, str) else str(v) for v in value]
        return parts[0] if len(parts) == 1 else " ".join(parts)
    return value if isinstance(value, str) else str(value)


def prepare_document_for_typesense(
    entity, search_fields, facet_fields=None, field_types=None, sort_fields=None
):
    doc = {
        "id": entity["_id"],
        "_id": entity["_id"],
        "type": entity.get("type", ""),
    }
    all_fields = set(search_fields)
    if facet_fields:
        all_fields.update(facet_fields)
    if sort_fields:
        all_fields.update(sort_fields)
    for field_path in all_fields:
        value = get_nested_value(entity, field_path)
        if value is None:
            continue
        flat_key = field_path.replace(".", "_")
        field_type = (field_types or {}).get(flat_key)
        if field_type:
            coerced = _coerce_value_to_field_type(value, field_type)
        elif isinstance(value, list):
            coerced = [v if isinstance(v, str) else str(v) for v in value]
        elif isinstance(value, str):
            coerced = value
        else:
            coerced = str(value)
        doc[flat_key] = _strip_tags(coerced)
    return doc


def resolve_related_entity_ids(
    collection, token, query_by, related_entity_types, cap=500, per_page=250
):
    """Identifiers of the related entities whose label matches ``token``.

    This runs through ``q``, so it is typo-tolerant: fuzzy matching survives on
    the relation side even though the relation filter itself matches exactly.

    Returns ``None`` — distinct from an empty list — when the token matches more
    than ``cap`` entities. It then says nothing about relations, and the caller
    drops it from the query rather than narrowing to the entity's own metadata.

    Filtering positively on the related entity types is deliberate — excluding the
    bibliographic types instead measured 7.5x slower.
    """
    client = get_typesense_client()
    if not client:
        return []
    params = {
        "q": token,
        "query_by": query_by,
        "per_page": per_page,
        "include_fields": "identifiers",
    }
    if related_entity_types:
        params["filter_by"] = f"type:[{','.join(related_entity_types)}]"

    identifiers = []
    matched = 0
    page = 1
    while True:
        try:
            result = client.collections[collection].documents.search(
                {**params, "page": page}
            )
        except Exception as e:
            log.warning(f"Typesense related entity lookup for '{token}' failed: {e}")
            return []
        if result.get("found", 0) > cap:
            return None
        hits = result.get("hits", [])
        for hit in hits:
            for identifier in hit.get("document", {}).get("identifiers", []):
                if identifier not in identifiers:
                    identifiers.append(identifier)
        matched += len(hits)
        # The cap bounds how many entities may match, not how many are read: a
        # token whose entity sits past the first page would otherwise stop
        # matching altogether.
        if not hits or matched >= min(result.get("found", 0), cap):
            break
        page += 1
    return identifiers


def multi_search_one(collection, params):
    """Run a single search over ``/multi_search``.

    A relation-aware ``filter_by`` runs well past the 4000 character limit the
    GET search endpoint imposes, so it has to be sent as a POST body.
    """
    client = get_typesense_client()
    if not client:
        return None
    try:
        response = client.multi_search.perform(
            {"searches": [{**params, "collection": collection}]}, {}
        )
    except Exception as e:
        log.warning(f"Typesense multi_search failed: {e}")
        return None
    results = response.get("results") or []
    if not results:
        return None
    result = results[0]
    if result.get("error"):
        log.warning(f"Typesense multi_search rejected the query: {result['error']}")
        return None
    return result


def multi_search_all_ids(collection, params, per_page=250, max_ids=10000):
    """Every matching ``_id`` for a ``/multi_search`` query, by paging.

    Needed when other filters still have to run in MongoDB: those are applied to
    the ids Typesense matched, so a single page would silently truncate them.
    """
    ids = []
    page = 1
    count = 0
    while True:
        result = multi_search_one(
            collection,
            {**params, "per_page": per_page, "page": page, "include_fields": "_id"},
        )
        if result is None:
            return None
        count = result.get("found", 0)
        hits = result.get("hits", [])
        ids.extend(hit["document"]["_id"] for hit in hits)
        if not hits or len(ids) >= min(count, max_ids):
            break
        page += 1
    return {"ids": ids[:max_ids], "count": count}
