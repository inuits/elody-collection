from configuration import get_object_configuration_mapper
from flask import g, make_response, request
from inuits_policy_based_auth import RequestContext
from policy_factory import authenticate, get_user_context_for_current_request
from resources.generic_object import GenericObjectDetailV2
from util import encode_content_type_header


class Document(GenericObjectDetailV2):
    def get(self, *, id, spec):
        self.__set_request(id, "GET")
        response_data = super().get(collection=None, id=id, spec=spec)
        if isinstance(response_data, dict):
            config = get_object_configuration_mapper().get(response_data["type"])
            etag_key = config.document_info().get("etag_key")
            # nosemgrep
            response = make_response(response_data, 200)
            response.set_etag(str(response_data.get(etag_key, "")))
            return response
        return response_data

    def put(self, *, id, spec):
        self.__set_request(id, "PUT")
        g.enable_parsers = True
        return super().put(
            collection=None, id=id, spec=spec, content=g.get("content", {})
        )

    @authenticate(
        RequestContext(request),
        user_context_getter=get_user_context_for_current_request,
    )
    def patch(self, *, id, spec):
        self.__set_request(id, "PATCH")
        g.enable_parsers = True
        content_type = encode_content_type_header(
            request.content_type, "application/json"
        )
        if content_type != "applicationjson":
            default_config = get_object_configuration_mapper().get("_default")
            serialize = default_config.serialization(
                content_type, default_config.SCHEMA_TYPE
            )
            document = self._check_if_collection_and_item_exists(None, id)
            g.content = serialize(request.get_data(), document_type=document["type"])
        return super().patch(
            collection=None, id=id, spec=spec, content=g.get("content", {})
        )

    def delete(self, *, id, spec):
        self.__set_request(id, "DELETE")
        return super().delete(collection=None, id=id, spec=spec)

    def __set_request(self, id, method):
        request.method = method
        request.path = f"/entities/{id}"
        request.view_args = {**(request.view_args or {}), "id": id}
