from collections import defaultdict
from unittest.mock import patch

import pytest
from storage import mongostore


@pytest.mark.parametrize("apply_default_entities_index", [True, False])
def test_ticket_lookups_are_indexed(apply_default_entities_index):
    with (
        patch.object(mongostore, "config", defaultdict(str, DB_ENGINE="mongo")),
        patch.object(mongostore, "MongoClient") as client,
    ):
        db = client.return_value.__getitem__.return_value.with_options.return_value
        mongostore.MongoStorageManager(
            apply_default_entities_index=apply_default_entities_index
        )

    db.abstracts.create_index.assert_called_once_with("identifiers")
