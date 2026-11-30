"""Azure backend: Cosmos DB for NoSQL containers (point reads and parameterized
queries, azure-cosmos) and Azure Functions over HTTPS. Credentials come from
azure-identity's DefaultAzureCredential (workload identity on AKS). The SDKs
are imported only when the backend is built."""

from __future__ import annotations

import itertools
import time
import json
import re
import urllib.error
import urllib.request

from bridge import BEARER, JSON_CONTENT_TYPE, MAX_RESULT_BYTES, Denied, NoRedirect, SecretFile, check_url, log_event, plain, valid_text

CONFIG_DEFAULTS = {
    "azure": {
        # containers: {"<container name>": {"partition_key": "/<attribute>"}}; default "/id",
        # and "/<access.partition_attribute>" for the access container.
        "cosmos": {"endpoint": "", "database": "", "containers": {}, "consistency_level": None, "timeout_seconds": 2, "page_size": 100},
        "functions": {"auth": "entra", "scope": None, "key_file": None, "context_header": "X-Tool-Context", "allow_http": False},
    }
}
SYSTEM_PROPERTIES = frozenset({"_rid", "_self", "_etag", "_attachments", "_ts", "_lsn"})
PARTITION_KEY_PATH = re.compile(r"^/[A-Za-z0-9_-]{1,128}$")
HEADER_NAME = re.compile(r"^[A-Za-z0-9-]{1,64}$")
RESERVED_HEADERS = {"authorization", "x-functions-key", "content-type", "content-length", "accept", "host"}
MAX_CONTEXT_HEADER_BYTES = 4096
FUNCTION_KEY_HEADER = "x-functions-key"
ITEM_QUERY = "SELECT * FROM c WHERE c[@attribute] = @value"
PREFIX_QUERY = "SELECT VALUE c[@sort] FROM c WHERE c[@partition] = @value AND STARTSWITH(c[@sort], @prefix)"


def partition_keys(config: dict) -> dict[str, str]:
    """Partition key path per container name: configured, else the defaults."""
    access = config["access"]
    out = {access["table"]: f"/{access['partition_attribute']}"}
    for name, settings in config["azure"]["cosmos"]["containers"].items():
        out[name] = settings.get("partition_key") if isinstance(settings, dict) else None
    return out


def check_config(config: dict) -> None:
    cosmos = config["azure"]["cosmos"]
    check_url(cosmos["endpoint"], False, "azure.cosmos.endpoint")
    if not valid_text(cosmos["database"], 255):
        raise ValueError("azure.cosmos.database is required")
    for name, path in partition_keys(config).items():
        if not isinstance(path, str) or not PARTITION_KEY_PATH.match(path):
            raise ValueError(f"azure.cosmos.containers.{name}.partition_key must be a top-level path such as /id")
    access = config["access"]
    if partition_keys(config)[access["table"]] != f"/{access['partition_attribute']}":
        raise ValueError("the access container must be partitioned by access.partition_attribute")
    if not 1 <= int(cosmos["page_size"]) <= 1000:
        raise ValueError("azure.cosmos.page_size must be 1..1000")
    if config["execution"]["mode"] == "function":
        _check_functions(config)


def _check_functions(config: dict) -> None:
    functions = config["azure"]["functions"]
    for kind, function in config["execution"]["function"]["functions"].items():
        check_url(function.get("url"), functions["allow_http"], f"execution.function.functions.{kind}.url")
    if functions["auth"] == "entra":
        if not valid_text(functions["scope"], 512):
            raise ValueError("azure.functions.scope is required with auth entra")
    elif functions["auth"] == "function_key":
        if not valid_text(functions["key_file"], 4096):
            raise ValueError("azure.functions.key_file is required with auth function_key")
    else:
        raise ValueError("azure.functions.auth must be entra or function_key")
    header = functions["context_header"]
    if not isinstance(header, str) or not HEADER_NAME.match(header) or header.lower() in RESERVED_HEADERS:
        raise ValueError("azure.functions.context_header must be a custom header name")


class CosmosStore:
    """Point reads and bounded, parameterized queries on a Cosmos DB database.

    A key lookup is a point read when the key attribute is `id` and the
    container is partitioned by `/id`; a single-partition query when the
    container is partitioned by the key attribute; otherwise a cross-partition
    query. Reads use the account (or client) consistency level, so `consistent`
    has no per-request effect here."""

    upstream_modules = ("azure",)

    def __init__(self, database, config: dict):
        self.database = database
        self.partition_keys = partition_keys(config)
        self.page_size = int(config["azure"]["cosmos"]["page_size"])
        self._containers: dict = {}

    def _container(self, name: str):
        container = self._containers.get(name)
        if container is None:
            container = self._containers[name] = self.database.get_container_client(name)
        return container

    @staticmethod
    def _item(raw: dict) -> dict:
        return plain({k: v for k, v in raw.items() if k not in SYSTEM_PROPERTIES})

    def get(self, table: str, key: dict, consistent: bool = True) -> dict | None:
        ((attribute, value),) = key.items()
        container = self._container(table)
        partition = self.partition_keys.get(table, "/id")
        if attribute == "id" and partition == "/id":
            return self._read(container, value)
        parameters = [{"name": "@attribute", "value": attribute}, {"name": "@value", "value": value}]
        scope = {"partition_key": value} if partition == f"/{attribute}" else {"enable_cross_partition_query": True}
        items = list(itertools.islice(container.query_items(ITEM_QUERY, parameters=parameters, max_item_count=2, **scope), 2))
        if len(items) > 1:
            log_event("store_key_not_unique", table=table)
            return None
        return self._item(items[0]) if items else None

    def _read(self, container, value: str) -> dict | None:
        try:
            return self._item(container.read_item(item=value, partition_key=value))
        except Exception as error:
            if getattr(error, "status_code", None) == 404:
                return None
            raise

    def consume_ticket(self, table: str, key: str, expires_at: int) -> bool:
        from azure.cosmos.exceptions import CosmosResourceExistsError

        try:
            self._container(table).create_item({"id": key, "ttl": expires_at - int(time.time()) + 60})
        except CosmosResourceExistsError:
            return False
        return True

    def sort_keys(self, table: str, partition_attribute: str, value: str, sort_attribute: str, prefix: str, max_pages: int = 10) -> set[str]:
        """Sort keys under one partition key that begin with `prefix`, at most `max_pages` pages."""
        parameters = [
            {"name": "@sort", "value": sort_attribute},
            {"name": "@partition", "value": partition_attribute},
            {"name": "@value", "value": value},
            {"name": "@prefix", "value": prefix},
        ]
        pages = self._container(table).query_items(PREFIX_QUERY, parameters=parameters, partition_key=value, max_item_count=self.page_size).by_page()
        out: set[str] = set()
        for page in itertools.islice(pages, max_pages):
            out.update(v for v in page if isinstance(v, str))
        if pages.continuation_token:
            log_event("access_query_truncated", pages=max_pages)
        return out


class FunctionsInvoker:
    """HTTPS POST to an Azure Functions URL per kind, without retries or
    redirects. The client context travels as a JSON header; a non-2xx answer
    is a function error."""

    def __init__(self, config: dict, credential=None):
        functions = config["azure"]["functions"]
        self.timeout = int(config["execution"]["function"]["timeout_seconds"]) + 2
        self.header = functions["context_header"]
        self.scope = functions["scope"]
        self.credential = credential
        self.key = SecretFile(functions["key_file"], minimum=16, maximum=4096) if functions["auth"] == "function_key" else None
        self._opener = urllib.request.build_opener(NoRedirect())

    def _authorization(self) -> dict:
        if self.key is None:
            return {"Authorization": BEARER + self.credential.get_token(self.scope).token}
        key = self.key.value()
        if not key:
            raise Denied(503, "function_key_unavailable")
        return {FUNCTION_KEY_HEADER: key.decode("ascii")}

    def __call__(self, function: dict, payload: bytes, context) -> tuple[int, str | None, bytes]:
        header = json.dumps(context, sort_keys=True, separators=(",", ":"))  # ASCII: \u escapes
        if len(header) > MAX_CONTEXT_HEADER_BYTES:
            raise Denied(502, "client_context_too_large")
        headers = {"Content-Type": JSON_CONTENT_TYPE, "Accept": JSON_CONTENT_TYPE, self.header: header, **self._authorization()}
        request = urllib.request.Request(function["url"], data=payload, headers=headers, method="POST")
        try:
            with self._opener.open(request, timeout=self.timeout) as response:  # scheme checked in check_config
                return response.status, None, response.read(MAX_RESULT_BYTES + 1)
        except urllib.error.HTTPError as error:  # non-2xx (redirects included): a function error
            with error:
                return error.code, f"HTTP{error.code}", error.read(MAX_RESULT_BYTES + 1)
        except urllib.error.URLError as error:
            if isinstance(error.reason, TimeoutError):
                raise TimeoutError("function call timed out") from None
            raise


def _credential():
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential()


def make_store(config: dict) -> CosmosStore:
    from azure.cosmos import CosmosClient

    cosmos = config["azure"]["cosmos"]
    timeout = int(cosmos["timeout_seconds"])
    client = CosmosClient(cosmos["endpoint"], credential=_credential(), consistency_level=cosmos["consistency_level"], connection_timeout=timeout, read_timeout=timeout, retry_total=2)
    return CosmosStore(client.get_database_client(cosmos["database"]), config)


def make_invoker(config: dict) -> FunctionsInvoker:
    return FunctionsInvoker(config, _credential() if config["azure"]["functions"]["auth"] == "entra" else None)
