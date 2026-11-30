from flask import request
from inuits_policy_based_auth import RequestContext

import mappers
from policy_factory import (
    apply_policies,
    authenticate,
    get_user_context_for_current_request,
)
from resources.base_resource import BaseResource
from resources.batch_read import read_entities_by_ids, requested_ids
from resources.elody._blueprint import api


class ElodyDocumentsByIds(BaseResource):
    @authenticate(RequestContext(request))
    def post(self, spec="elody"):
        ids = requested_ids(request.get_json(silent=True))
        method, path, view_args = request.method, request.path, request.view_args
        try:
            return read_entities_by_ids(ids, lambda id: self.__read_one(id, spec))
        finally:
            request.method, request.path, request.view_args = method, path, view_args

    def __read_one(self, id, spec):
        request.method = "GET"
        request.path = f"/entities/{id}"
        request.view_args = {"id": id}
        return self.__read_authorized(id, spec)

    @apply_policies(
        RequestContext(request),
        user_context_getter=get_user_context_for_current_request,
    )
    def __read_authorized(self, id, spec):
        item = self._check_if_collection_and_item_exists(None, id)
        return mappers.map_data_according_to_accept_header(
            item, "application/json", "entity", [], spec, request.args
        )


def resource_rules():
    return [
        {
            "route": "/elody/v1/entities/by-ids",
            "resource": ElodyDocumentsByIds,
            "api": api,
        },
        {"route": "/entities/by-ids", "resource": ElodyDocumentsByIds, "api": api},
    ]
