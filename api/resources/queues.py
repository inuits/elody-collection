from datetime import UTC, datetime
from time import sleep

from config_access import config
from configuration import get_object_configuration_mapper
from elody.job import handle_parent_job_finished
from elody.object_configurations.job_configuration import Status
from elody.util import (
    get_item_metadata_value,
    get_item_relation_key,
    get_raw_id,
    mediafile_is_public,
)
from logging_elody.log import log
from rabbit import get_rabbit
from storage.storagemanager import StorageManager


def __argument_wrapper(
    *, queue_name, routing_key, single_active_consumer=False, full_message_object=False
):
    arguments = {"routing_key": routing_key}
    if config["AMQP_MANAGER"] == "amqpstorm_flask":
        arguments["queue_name"] = queue_name
        if full_message_object:
            arguments["full_message_object"] = full_message_object
        queue_arguments = {}
        if config["QUEUE_TYPE"]:
            queue_arguments.update({"x-queue-type": config["QUEUE_TYPE"]})
        if single_active_consumer:
            queue_arguments.update({"x-single-active-consumer": True})
        if queue_arguments:
            arguments["queue_arguments"] = queue_arguments
    return arguments


def __is_malformed_message(data, fields):
    if not all(x in data for x in fields):
        log.error(f"Message malformed: missing one of {fields}")
        return True
    return False


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-update_parent_relation_values",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.child_relation_changed",
    ),
)
def update_parent_relation_values(routing_key, body, message_id):
    data = body["data"]
    if __is_malformed_message(data, ["collection", "parent_id"]):
        return
    StorageManager().get_db_engine().update_parent_relation_values(
        data["collection"],
        data["parent_id"],
    )


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-add_entity_to_history",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.entity_changed",
    ),
)
def add_entity_to_history(routing_key, body, message_id):
    data = body["data"]
    entity_id = data["location"].removeprefix("/entities/")
    unchanged_entity = data.get("unchanged_entity")
    return add_item_to_history(entity_id, data, unchanged_entity)


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-add_mediafile_to_history",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.mediafile_changed",
    ),
)
def add_mediafile_to_history(routing_key, body, message_id):
    data = body["data"]
    mediafile_id = get_raw_id(data.get("mediafile"))
    unchanged_mediafile = data.get("old_mediafile")
    return add_item_to_history(
        mediafile_id,
        data,
        unchanged_mediafile,
        "mediafiles",
        ["mediafile", "old_mediafile"],
    )


def add_item_to_history(
    id,
    data,
    unchanged_item=None,
    collection="entities",
    required_fields=["location", "type"],  # noqa: B006
):
    storage = StorageManager().get_db_engine()
    if __is_malformed_message(data, required_fields):
        return

    item = storage.get_item_from_collection_by_id(collection, id)
    relations = storage.get_collection_item_relations(collection, id, True)
    content = {
        "object": item,
        "timestamp": datetime.now(UTC),
        "collection": collection,
        "relations": relations,
    }

    if unchanged_item:
        unchanged_item.pop("date_updated", None)
        unchanged_item.pop("date_created", None)

        item_date_updated = item.pop("date_updated", None)
        item_date_created = item.pop("date_created", None)
        if unchanged_item != item:
            item["date_updated"] = item_date_updated
            item["date_created"] = item_date_created
            content["entity"] = item
            storage.save_item_to_collection("history", content)
    else:
        storage.save_item_to_collection("history", content)


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-add_scan_info_to_mediafile",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.file_scanned",
    ),
)
def add_scan_info_to_mediafile(routing_key, body, message_id):
    data = body["data"]
    if __is_malformed_message(data, ["clamav_version", "infected", "mediafile_id"]):
        return
    storage = StorageManager().get_db_engine()
    content = {
        "scan_info": {
            "clamav_version": data["clamav_version"],
            "datetime": body["time"],
            "infected": data["infected"],
        },
    }
    if data["infected"]:
        metadata = storage.get_collection_item_sub_item(
            "mediafiles",
            data["mediafile_id"],
            "metadata",
            [],
        )
        for item in [x for x in metadata if x["key"] == "publication_status"]:
            item["value"] = "infected"
        content["metadata"] = metadata
    storage.patch_item_from_collection("mediafiles", data["mediafile_id"], content)


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-update_job",
        routing_key=[
            f"{config['ROUTING_KEY_PREFIX']}.job_changed",
            f"{config['ROUTING_KEY_PREFIX']}.job_created",
        ],
        single_active_consumer=True,
    ),
)
def handle_job_change(routing_key, body, message_id):
    if not body["data"].get("patch"):
        create_job(routing_key, body, message_id)
    else:
        update_job(routing_key, body, message_id)


def update_job(routing_key, body, message_id):
    try:
        job_id = body["data"].get("id", body["data"].get("_id"))
        object_config = get_object_configuration_mapper().get("job")
        collection = object_config.crud()["collection"]

        if job_id and collection:
            storage = StorageManager().get_db_engine()
            document = storage.get_item_from_collection_by_id(collection, job_id)
            if not document:
                sleep(5)
                document = storage.get_item_from_collection_by_id(collection, job_id)
            if not document:
                return
            current_status = get_item_metadata_value(document, "status")
            new_status = get_item_metadata_value(body["data"]["patch"], "status")
            if current_status != "failed" or new_status == "failed":
                log.info(f"Updating job {job_id} with patch {body['data']['patch']}")
                storage.patch_item_from_collection_v2(
                    collection,
                    document,
                    body["data"]["patch"],
                    "elody",
                    run_post_crud_hook=False,
                )
                parent_job_id = get_item_relation_key(document, "hasParentJob")
                if parent_job_id and new_status and current_status != new_status:
                    _handle_status_update(
                        parent_job_id,
                        collection,
                        current_status,
                        new_status,
                    )

    except Exception as exception:  # noqa: BLE001
        log.exception(
            f"{exception.__class__.__name__}: {exception}",
            info_labels={"mq_message": body},
            exc_info=exception,
        )


def _handle_status_update(job_id, collection, current_status, new_status):
    if current_status == new_status:
        return

    storage = StorageManager().get_db_engine()
    parent_job = storage.get_item_from_collection_by_id(collection, job_id)
    if not parent_job:
        sleep(5)
        parent_job = storage.get_item_from_collection_by_id(collection, job_id)
    if not parent_job:
        return
    if not get_item_metadata_value(parent_job, "child_jobs"):
        return

    parent_job = storage.increment_metadata_values(
        id=job_id,
        collection=collection,
        metadata_key="child_jobs",
        increment_fields={
            current_status: -1,
            new_status: 1,
        },
    )

    parent_status = next(
        metadata_entry.get("value", None)
        for metadata_entry in parent_job.get("metadata", [{}])
        if metadata_entry.get("key") == "status"
    )

    finished, parent_child_status_value = _check_parent_children_status(parent_job)
    if finished:
        log.info(f"Finishing Parent Job: {job_id}")
        handle_parent_job_finished(
            job_id,
            parent_child_status_value,
            get_rabbit=get_rabbit,
        )
    elif parent_status == Status.FINISHED and new_status not in (
        Status.FINISHED,
        Status.WARNING,
        Status.FAILED,
    ):
        _handle_parent_wrong_status(job_id, collection)


def _check_parent_children_status(document) -> tuple[bool, dict[str, str]]:

    parent_children_status = next(
        metadata_entry
        for metadata_entry in document.get("metadata", [])
        if metadata_entry.get("key") == "child_jobs"
    )
    if parent_children_status is not None:
        parent_child_status_value = parent_children_status["value"]
        child_jobs_initiated = parent_child_status_value["initiated"]
        child_jobs_queued = parent_child_status_value["queued"]
        child_jobs_running = parent_child_status_value["running"]
        child_jobs_failed = parent_child_status_value["failed"]
        child_jobs_finished = parent_child_status_value["finished"]
        child_jobs_warning = parent_child_status_value["warning"]

        if (
            child_jobs_queued == 0
            and child_jobs_running == 0
            and (child_jobs_failed + child_jobs_finished + child_jobs_warning)
            == child_jobs_initiated
        ):
            return True, parent_child_status_value
        return False, parent_child_status_value
    return False, {}


def _handle_parent_wrong_status(parent_job_id, collection):
    storage = StorageManager().get_db_engine()
    object_config = get_object_configuration_mapper().get("job")
    collection = object_config.crud()["collection"]
    parent_job = storage.get_item_from_collection_by_id(
        collection=collection,
        id=parent_job_id,
    )
    if not parent_job:
        return

    finished, _ = _check_parent_children_status(
        parent_job,
    )  # checking again to make sure nothing changed in the meantime

    if not finished:
        log.info(f"Moving parent job back to running: {parent_job_id}")
        object_config.crud()["start_job"](parent_job_id, get_rabbit=get_rabbit)


def _attach_child(parent_job_id, collection):
    storage = StorageManager().get_db_engine()
    object_config = get_object_configuration_mapper().get("job")
    collection = object_config.crud()["collection"]
    parent_job = storage.get_item_from_collection_by_id(
        collection=collection,
        id=parent_job_id,
    )
    if not parent_job:
        sleep(5)
        parent_job = storage.get_item_from_collection_by_id(
            collection=collection,
            id=parent_job_id,
        )
    if not parent_job:
        return
    if parent_job and get_item_metadata_value(parent_job, "child_jobs"):
        parent_job = storage.increment_metadata_values(
            parent_job_id,
            collection,
            "child_jobs",
            {"initiated": 1, "queued": 1},
        )


def create_job(routing_key, body, message_id):
    try:
        job = body["data"]
        object_config = get_object_configuration_mapper().get("job")
        collection = object_config.crud().get("collection", "jobs")
        storage = StorageManager().get_db_engine()
        storage.save_item_to_collection_v2(collection, job, run_post_crud_hook=False)

        parent_job_id = get_item_relation_key(job, "hasParentJob")
        if parent_job_id:
            _attach_child(parent_job_id, collection)

    except Exception as exception:  # noqa: BLE001
        log.exception(
            f"{exception.__class__.__name__}: {exception}",
            body["data"],
            exc_info=exception,
        )


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-handle_mediafile_status_change",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.mediafile_changed",
    ),
)
def handle_mediafile_status_change(routing_key, body, message_id):
    data = body["data"]
    if __is_malformed_message(data, ["mediafile", "old_mediafile"]):
        return
    storage = StorageManager().get_db_engine()
    old_publication_status = get_item_metadata_value(
        data["old_mediafile"],
        "publication_status",
    )
    new_publication_status = get_item_metadata_value(
        data["mediafile"],
        "publication_status",
    )
    if old_publication_status == new_publication_status:
        return
    if mediafile_is_public(data["mediafile"]):
        return
    storage.handle_mediafile_status_change(data["mediafile"])
    storage.reindex_mediafile_parents(data["mediafile"])


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-handle_mediafiles_added_for_entity",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.mediafiles_added_for_entity",
    ),
)
def handle_mediafiles_added_for_entity(routing_key, body, message_id):
    data = body["data"]
    mediafiles = data["mediafiles"]
    entity_id = get_raw_id(data["entity"])
    storage = StorageManager().get_db_engine()
    for mediafile in mediafiles:
        process_mediafile(storage, mediafile, entity_id)


def process_mediafile(storage, mediafile, entity_id):
    if entity_id:
        entity = storage.get_item_from_collection_by_id("entities", entity_id)
        entity_relations = entity.get("relations", [])

        if txt_relation := has_ocr_operation(entity_relations, "txt"):
            process_ocr([mediafile], txt_relation)
        if alto_relation := has_ocr_operation(entity_relations, "alto"):
            process_ocr([mediafile], alto_relation)
        if pdf_relation := has_ocr_operation(entity_relations, "pdf"):
            storage.delete_collection_item_relations(
                "entities",
                entity_id,
                [pdf_relation],
            )
            storage.delete_item_from_collection("mediafiles", pdf_relation.get("key"))
            process_ocr([mediafile], pdf_relation)


def process_ocr(mediafiles_data, operation_relation):
    body = create_ocr_body(mediafiles_data, operation_relation)
    get_rabbit().send(body, routing_key=f"{config['ROUTING_KEY_PREFIX']}.ocr_request")


def add_relation(storage, collection, body, item_id):
    payload = [
        {
            "key": body.get("id_new_mediafile"),
            "label": "hasMediafile",
            "type": "belongsTo",
            "is_ocr": True,
            "operation": body.get("operation"),
            "lang": body.get("lang"),
        },
    ]
    storage.patch_collection_item_relations(collection, item_id, payload)


def has_ocr_operation(relations, operation):
    for relation in relations:
        if (
            relation.get("type") == "belongsTo"
            and relation.get("is_ocr")
            and relation.get("operation") == operation
        ):
            return relation
    return ""


def create_ocr_body(mediafiles_data, relation):
    operation = relation.get("operation", "pdf")
    lang = relation.get("lang", "eng")
    return {
        "operation": operation,
        "lang": lang,
        "mediafile_image_data": mediafiles_data,
    }


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-handle_mediafile_deleted",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.mediafile_deleted",
    ),
)
def handle_mediafile_deleted(routing_key, body, message_id):
    data = body["data"]
    deleted_mediafile = data["mediafile"]
    if __is_malformed_message(data, ["linked_entities", "mediafile"]):
        return
    storage = StorageManager().get_db_engine()
    ocr_keys = []
    for relation in deleted_mediafile.get("relations", []):
        if relation.get("is_ocr"):
            mediafile_id = relation.get("key")
            mediafile = storage.get_item_from_collection_by_id(
                "mediafiles",
                mediafile_id,
            )

            if mediafile and mediafile.get("technical_origin") != "original":
                ocr_keys.append(mediafile_id)
                storage.delete_item_from_collection("mediafiles", mediafile_id)

    for relation in deleted_mediafile.get("relations", []):
        if relation.get("type") == "belongsTo" and "is_ocr" not in relation:
            entity = storage.get_item_from_collection_by_id(
                "entities",
                relation.get("key"),
            )
            if entity:
                entity_relations = entity.get("relations", [])
                if pdf_relation := has_ocr_operation(entity_relations, "pdf"):
                    storage.delete_collection_item_relations(
                        "entities",
                        get_raw_id(entity),
                        [pdf_relation],
                    )
                    storage.delete_item_from_collection(
                        "mediafiles",
                        pdf_relation.get("key"),
                    )
                    entity_mediafiles_ids = []
                    for relation in entity_relations:
                        if (
                            relation.get("type") == "hasMediafile"
                            and relation.get("label") == "hasMediafile"
                        ):
                            entity_mediafiles_ids.append(relation.get("key"))
                    if len(entity_mediafiles_ids) > 0:
                        mediafile_image_data = []
                        for mediafile_id in entity_mediafiles_ids:
                            mediafile = storage.get_item_from_collection_by_id(
                                "mediafiles",
                                mediafile_id,
                            )
                            mediafile_image_data.append(mediafile)
                        process_ocr(mediafile_image_data, pdf_relation)
                for entity_relation in entity_relations:
                    if entity_relation.get("key") in ocr_keys:
                        storage.delete_collection_item_relations(
                            "entities",
                            get_raw_id(entity),
                            [entity_relation],
                        )
    if "entity_id" in data["linked_entities"]:
        storage.handle_mediafile_deleted(data["linked_entities"])
        storage.reindex_mediafile_parents(parents=data["linked_entities"])


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-sync_entity_to_typesense",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.entity_changed",
        full_message_object=True,
    ),
    auto_ack=False,
)
def sync_entity_to_typesense(message):
    if config["AMQP_MANAGER"] != "amqpstorm_flask":
        return
    # Manual ack (auto_ack=False): the message is acknowledged only after the
    # entity is successfully indexed. This means a consumer disconnect mid-flight
    # re-queues the message instead of losing it (which auto-ack does), and an
    # indexing failure is retried once before being dropped to the reconcile job
    # as a last resort -- so a transient hiccup no longer silently drops an
    # entity from the search index.
    from search.typesense_client import (
        ensure_collection,
        get_collection_field_types,
        prepare_document_for_typesense,
        upsert_document,
    )

    entity_id = None
    try:
        data = message.json()["data"]
        if __is_malformed_message(data, ["location", "type"]):
            message.ack()
            return

        entity_id = data["location"].removeprefix("/entities/")
        entity_type = data.get("type", "")

        object_config = get_object_configuration_mapper().get(entity_type or "entities")
        ts_config = object_config.crud().get("typesense", {})
        if not ts_config.get("enabled"):
            message.ack()
            return

        collection = object_config.crud().get("collection", "entities")
        storage = StorageManager().get_db_engine()
        entity = storage.get_item_from_collection_by_id(collection, entity_id)
        if not entity:
            message.ack()
            return

        ts_collection = ts_config.get("collection", "entities")
        ensure_collection(
            ts_collection,
            facet_fields=ts_config.get("facet_fields", []),
            infix_fields=ts_config.get("infix_fields", []),
            array_fields=ts_config.get("array_fields", []),
            sort_fields=ts_config.get("sort_fields", []),
            group_fields=ts_config.get("group_fields", []),
        )
        doc = prepare_document_for_typesense(
            entity,
            ts_config.get("search_fields", []),
            facet_fields=ts_config.get("facet_fields", []),
            sort_fields=ts_config.get("sort_fields", []),
            field_types=get_collection_field_types(ts_collection),
        )
        if not upsert_document(ts_collection, doc):
            raise RuntimeError(
                f"Typesense upsert failed for collection '{ts_collection}'"
            )
        message.ack()
    except Exception as exception:
        log.error(
            f"Failed to sync entity {entity_id} to Typesense: "
            f"{exception.__class__.__name__}: {exception}"
        )
        if message.redelivered:
            # Already retried once: drop it and let the reconcile job recover it,
            # instead of hot-looping on a deterministic failure.
            message.reject(requeue=False)
        else:
            message.reject(requeue=True)


@get_rabbit().queue(
    **__argument_wrapper(
        queue_name=f"{config['QUEUE_PREFIX']}-delete_entity_from_typesense",
        routing_key=f"{config['ROUTING_KEY_PREFIX']}.entity_deleted",
        full_message_object=True,
    ),
    auto_ack=False,
)
def delete_entity_from_typesense(message):
    if config["AMQP_MANAGER"] != "amqpstorm_flask":
        return
    # Manual ack, mirroring sync_entity_to_typesense: ack only after the delete
    # succeeds, so a dropped event no longer leaves a deleted entity lingering in
    # the search index. A missing document already counts as success (idempotent).
    from search.typesense_client import delete_document

    entity_id = None
    try:
        data = message.json()["data"]
        entity_id = data.get("entity_id") or data.get("_id")
        entity_type = data.get("type", "")
        if not entity_id:
            log.warning("delete_entity_from_typesense: no entity_id in message")
            message.ack()
            return

        object_config = get_object_configuration_mapper().get(entity_type)
        ts_config = object_config.crud().get("typesense", {})
        if not ts_config.get("enabled"):
            message.ack()
            return

        ts_collection = ts_config.get("collection", "entities")
        if not delete_document(ts_collection, entity_id):
            raise RuntimeError(
                f"Typesense delete failed for collection '{ts_collection}'"
            )
        message.ack()
    except Exception as exception:
        log.error(
            f"Failed to delete entity {entity_id} from Typesense: "
            f"{exception.__class__.__name__}: {exception}"
        )
        if message.redelivered:
            message.reject(requeue=False)
        else:
            message.reject(requeue=True)
