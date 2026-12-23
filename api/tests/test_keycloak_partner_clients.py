from unittest.mock import MagicMock

from services.idp.keycloak_service import KeycloakService


def keycloak_service():
    service = KeycloakService.__new__(KeycloakService)
    service._client_id = "frontend"
    service._keycloak_admin = MagicMock()
    service._keycloak_admin.create_client.return_value = "client-uuid"
    service._keycloak_admin.get_client_service_account_user.return_value = {
        "id": "service-account-id"
    }
    service._keycloak_admin.get_client_id.return_value = "frontend-uuid"
    service._keycloak_admin.get_client_role.side_effect = lambda _, role: {
        "name": role
    }
    return service


def test_a_client_without_an_email_leaves_the_service_account_alone():
    service = keycloak_service()

    client_uuid = service.create_client_and_set_email(
        {"clientId": "partner_dev_jan", "name": "partner_dev_jan"},
        None,
        roles=["partner"],
    )

    assert client_uuid == "client-uuid"
    service._keycloak_admin.update_user.assert_not_called()
    service._keycloak_admin.assign_client_role.assert_called_once_with(
        "service-account-id", "frontend-uuid", [{"name": "partner"}]
    )


def test_a_client_with_an_email_puts_it_on_the_service_account():
    service = keycloak_service()

    service.create_client_and_set_email(
        {"clientId": "partner_jan", "name": "partner_jan"}, "jan@example.org"
    )

    service._keycloak_admin.update_user.assert_called_once_with(
        "service-account-id", {"id": "service-account-id", "email": "jan@example.org"}
    )
