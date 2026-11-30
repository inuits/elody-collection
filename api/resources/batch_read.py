from werkzeug.exceptions import BadRequest, Forbidden, NotFound

MAX_IDS = 200


def requested_ids(body):
    ids = body.get("ids") if isinstance(body, dict) else None
    if (
        not isinstance(ids, list)
        or len(ids) > MAX_IDS
        or not all(isinstance(id, str) and id for id in ids)
    ):
        raise BadRequest(f"Expected 'ids': a list of at most {MAX_IDS} entity ids.")
    return ids


def read_entities_by_ids(ids, read_one):
    results, forbidden, missing = {}, [], []
    for id in dict.fromkeys(ids):
        try:
            results[id] = read_one(id)
        except Forbidden:
            forbidden.append(id)
        except NotFound:
            missing.append(id)
    return {"results": results, "forbidden": forbidden, "missing": missing}
