from typing import NotRequired, TypedDict


class KeycloakClientRepresentation(TypedDict):
    clientId: str
    name: str
    serviceAccountsEnabled: bool
    protocolMappers: NotRequired[list[dict]]
