import json
from collections import defaultdict
from importlib import import_module
from pathlib import Path

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from config_access import config, init_config
from configuration import get_features, get_route_mapper, init_mappers
from cors import add_cors_headers
from elody.error_codes import ErrorCode, get_error_code, get_read
from elody.exceptions import NotFoundException
from elody.loader import load_jobs
from elody.observability import init_observability, record_exception
from elody.util import CustomJSONEncoder
from flask import Flask, Response, g, jsonify, make_response, request
from flask.json.provider import DefaultJSONProvider
from flask_swagger_ui import get_swaggerui_blueprint
from health import init_health_check
from logging_elody.log import log
from maintenance import block_writes
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from plugins import concatenated, get_plugins
from policy_factory import get_user_context, init_policy_factory
from rabbit import get_rabbit, init_rabbit
from tracing import init_tracer
from validation.util import warm_up_validators
from werkzeug.exceptions import Forbidden, HTTPException, NotFound, Unauthorized
from werkzeug.middleware.proxy_fix import ProxyFix

SWAGGER_URL = "/api/docs"  # URL for exposing Swagger UI (without trailing '/')
API_URL = (
    "/spec/dams-collection-api.json"  # Our API url (can of course be a local resource)
)


class ElodyJSONProvider(DefaultJSONProvider):
    def dumps(self, obj, **kwargs):
        return json.dumps(obj, cls=CustomJSONEncoder, **kwargs)

    def loads(self, s, **kwargs):
        return json.loads(s, **kwargs)


def __process_resource_rules(rules):
    rules_map = dict(
        sorted(
            {
                rule["route"]: (rule["route"], rule["resource"], rule["api"])
                for rule in rules
            }.items()
        )
    )
    grouped_rules = defaultdict(list)
    for route, resource, api in rules_map.values():
        grouped_rules[(resource, api)].append(
            get_route_mapper().get(resource.__name__, route)
        )
    for (resource, api), routes in grouped_rules.items():
        api.add_resource(resource, *routes)


def load_sentry():
    def before_send(event, hint):
        if "exc_info" in hint:
            _exc_type, exc_value, _tb = hint["exc_info"]
            status_code = getattr(exc_value, "code", None)

            if status_code:
                if 400 <= status_code < 500:
                    return None

        return event

    if config["GLITCH_TIP_ENABLED"]:
        import sentry_sdk
        from sentry_sdk.integrations.flask import FlaskIntegration

        sentry_sdk.init(
            dsn=config["GLITCH_TIP_DSN"],
            integrations=[FlaskIntegration()],
            ignore_errors=[NotFoundException, NotFound, Forbidden, Unauthorized],
            environment=config["NOMAD_NAMESPACE"],
            before_send=before_send,
        )


def load_specs(app):
    resource_rules = []
    resources_path = Path(app.root_path) / "resources"
    specs_dict = get_features().get("specs", {})
    for spec in specs_dict.keys():
        specs_path = resources_path / spec
        resource_paths = [p for p in specs_path.glob("*.py") if p.name != "__init__.py"]
        for sub_spec_module in get_features()["specs"][spec].keys():
            resource_paths.extend(
                [
                    p
                    for p in specs_path.glob(f"{sub_spec_module}/*.py")
                    if p.name != "__init__.py"
                ]
            )
        for resource_path in resource_paths:
            try:
                rel_path = resource_path.relative_to(app.root_path)
                no_ext_path = rel_path.with_suffix("")
                module_path = ".".join(no_ext_path.parts)
                # nosemgrep
                module = import_module(module_path)
                try:
                    app.register_blueprint(module.blueprint)
                except AttributeError:
                    rules = module.resource_rules()
                    resource_rules.extend(rules)
            except ModuleNotFoundError:
                pass
    return resource_rules


def register_plugin_blueprints(app):
    for blueprint in concatenated(lambda plugin: plugin.blueprints()):
        app.register_blueprint(blueprint)


def load_plugin_jobs(scheduler):
    for job, expression in concatenated(lambda plugin: plugin.jobs()):
        scheduler.add_job(job, CronTrigger.from_crontab(expression))


def init_app_and_api():
    from init_api import init_api

    app = Flask(__name__)
    init_config(app)
    app.config["RESTFUL_JSON"] = {"cls": CustomJSONEncoder}
    app.json = ElodyJSONProvider(app)
    app.wsgi_app = ProxyFix(app.wsgi_app, x_prefix=1)
    app.secret_key = config["SECRET_KEY"]
    register_plugin_blueprints(app)
    resource_rules = load_specs(app)
    # Plugin rules come last, so they win over spec rules for the same route
    resource_rules.extend(concatenated(lambda plugin: plugin.resource_rules()))
    __process_resource_rules(resource_rules)
    init_rabbit(app)
    register_swaggerui(app)
    init_health_check(app, database_available, rabbit_available)
    init_policy_factory()
    api = init_api(app)

    log.info("Warming up validators")
    warm_up_validators()
    log.info("Finished warming up validators")
    return app, api


def init_scheduler():
    load_background_scheduler = config["LOAD_BACKGROUND_SCHEDULER"]
    if load_background_scheduler:
        scheduler = BackgroundScheduler()
        scheduler.start()
        return scheduler


def register_exporter(app, api):
    from prometheus_flask_exporter import RESTfulPrometheusMetrics

    metrics = RESTfulPrometheusMetrics(app, api, group_by="url_rule")
    metrics.info("collection_api_info", "Metrics for collection-api", version="0.0.1")


def register_swaggerui(app):
    swaggerui_blueprint = get_swaggerui_blueprint(SWAGGER_URL, API_URL)
    app.register_blueprint(swaggerui_blueprint)


def database_available():
    from storage.storagemanager import StorageManager

    return True, StorageManager().get_db_engine().check_health()


def rabbit_available():
    connection = get_rabbit().get_connection()
    if connection.is_open:
        return True, "Successfully reached RabbitMQ"
    return False, "Failed to reach RabbitMQ"


init_mappers()
load_sentry()
tracer = init_tracer()
app, api = init_app_and_api()
FlaskInstrumentor().instrument_app(app)
# metrics, logs and outgoing requests too, when a collector is configured
init_observability(app)

if scheduler := init_scheduler():
    load_jobs(scheduler, None)
    load_plugin_jobs(scheduler)


if config["ENABLE_METRICS"]:
    register_exporter(app, api)

for plugin in get_plugins():
    plugin.init_app(app, api)


@app.before_request
def maintenance():
    return block_writes(request, config["MAINTENANCE_MODE"])


@app.before_request
def set_dry_run():
    # nosemgrep
    g.dry_run = bool(request.args.get("dry_run", 0, int) or request.args.get("soft"))


@app.errorhandler(HTTPException)
@app.errorhandler(Exception)
def exception(exception):
    item = {}
    try:
        item = get_user_context().bag.get("requested_item", {})
        if not item:
            item = get_user_context().bag.get("item_being_processed")
    except Exception:
        pass
    record_exception(exception)
    if exception.__class__ != NotFound:
        log.exception(
            f"{exception.__class__.__name__}: {exception}", item, exc_info=exception
        )
    if isinstance(exception, HTTPException):
        return jsonify(message=exception.description), exception.code or 500
    return jsonify(message=f"{exception.__class__.__name__}: {exception}"), 500


# Registered before the intercepts: Flask runs after_request hooks in reverse,
# so this runs last and also covers the responses they replace.
@app.after_request
def cors(response: Response):
    return add_cors_headers(request, response, config["CORS_ALLOWED_ORIGINS"])


@app.after_request
def intercept_403(response: Response):
    if response.status_code == 403:
        restricted_keys = get_user_context().bag.get("restricted_keys", [])
        if len(restricted_keys) > 0:
            return make_response(
                jsonify(
                    message=f"{get_error_code(ErrorCode.INSUFFICIENT_PERMISSIONS, get_read())} | restricted_keys:{restricted_keys} - You don't have the permission to create/update/delete the following fields: {restricted_keys}.",
                    restricted_keys=restricted_keys,
                ),
                response.status_code,
            )
        if api.handle_error(Forbidden()).get_data() == response.get_data():
            return make_response(
                jsonify(
                    message=f"{get_error_code(ErrorCode.INSUFFICIENT_PERMISSIONS_WITHOUT_VARS, get_read())} - You don't have the permission to create/update/delete this resource."
                ),
                403,
            )
    return response


@app.after_request
def intercept_401(response: Response):
    if response.status_code == 401:
        message = (
            (response.get_json() or {}).get("message")
            or "The access token provided is expired, revoked, malformed, or invalid for other reasons."
        )
        return make_response(
            jsonify(
                message=f"{get_error_code(ErrorCode.INVALID_TOKEN, get_read())} - {message}"
            ),
            401,
        )
    return response


if __name__ == "__main__":
    app.run()
