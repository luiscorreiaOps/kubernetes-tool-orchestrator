"""AWS backend: DynamoDB tables (GetItem/Query) and AWS Lambda functions
(synchronous Invoke), through boto3 and the default credential chain (IRSA,
EKS Pod Identity, ...). boto3 is imported only when the backend is built."""

from __future__ import annotations

import base64

from bridge import MAX_RESULT_BYTES, Denied, canonical_json, check_url, log_event, plain

CONFIG_DEFAULTS = {"aws": {"region": None, "endpoint_url": None, "lambda_endpoint_url": None}}
MAX_CLIENT_CONTEXT_CHARS = 3583  # Lambda ClientContext limit (base64)


def check_config(config: dict) -> None:
    aws = config["aws"]
    for field in ("endpoint_url", "lambda_endpoint_url"):
        if aws.get(field) is not None:  # local emulators and VPC endpoints
            check_url(aws[field], True, f"aws.{field}")


class DynamoStore:
    """Catalog reads and conditional ticket consumption on a DynamoDB client."""

    upstream_modules = ("botocore", "boto3")

    def __init__(self, client):
        from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

        self.client = client
        self._deserializer = TypeDeserializer()
        self._serializer = TypeSerializer()

    def _item(self, raw: dict | None) -> dict | None:
        if raw is None:
            return None
        return plain({k: self._deserializer.deserialize(v) for k, v in raw.items()})

    def get(self, table: str, key: dict, consistent: bool = True) -> dict | None:
        response = self.client.get_item(TableName=table, Key={k: self._serializer.serialize(v) for k, v in key.items()}, ConsistentRead=consistent)
        return self._item(response.get("Item"))

    def consume_ticket(self, table: str, key: str, expires_at: int) -> bool:
        try:
            self.client.put_item(
                TableName=table,
                Item={"id": {"S": key}, "expires_at": {"N": str(expires_at + 60)}},
                ConditionExpression="attribute_not_exists(id)",
            )
        except self.client.exceptions.ConditionalCheckFailedException:
            return False
        return True

    def sort_keys(self, table: str, partition_attribute: str, value: str, sort_attribute: str, prefix: str, max_pages: int = 10) -> set[str]:
        """Sort keys under one partition key that begin with `prefix` (strongly consistent)."""
        request = {
            "TableName": table,
            "KeyConditionExpression": "#p = :v AND begins_with(#s, :prefix)",
            "ExpressionAttributeNames": {"#p": partition_attribute, "#s": sort_attribute},
            "ExpressionAttributeValues": {":v": {"S": value}, ":prefix": {"S": prefix}},
            "ProjectionExpression": "#s",
            "ConsistentRead": True,
        }
        out: set[str] = set()
        for _ in range(max_pages):
            response = self.client.query(**request)
            for raw in response.get("Items", []):
                item = self._item(raw)
                if isinstance(item.get(sort_attribute), str):
                    out.add(item[sort_attribute])
            if "LastEvaluatedKey" not in response:
                return out
            request["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        log_event("access_query_truncated", pages=max_pages)
        return out


class LambdaInvoker:
    """Synchronous Lambda Invoke without retries (a tool call may have side effects).
    The client context reaches the function as `context.client_context.custom`."""

    def __init__(self, client):
        self.client = client

    def __call__(self, function: dict, payload: bytes, context) -> tuple[int, str | None, bytes]:
        client_context = base64.b64encode(canonical_json({"custom": context})).decode()
        if len(client_context) > MAX_CLIENT_CONTEXT_CHARS:
            raise Denied(502, "client_context_too_large")
        request = {"FunctionName": function["name"], "InvocationType": "RequestResponse", "Payload": payload, "ClientContext": client_context}
        if function.get("qualifier"):
            request["Qualifier"] = function["qualifier"]
        response = self.client.invoke(**request)
        body = response["Payload"].read(MAX_RESULT_BYTES + 1)
        return int(response.get("StatusCode", 0)), response.get("FunctionError"), body


def _client(service: str, config: dict, endpoint_url: str | None, connect: int, read: int, attempts: int):
    import boto3
    from botocore.config import Config

    return boto3.client(
        service,
        region_name=config["aws"].get("region"),
        endpoint_url=endpoint_url,
        config=Config(connect_timeout=connect, read_timeout=read, retries={"mode": "standard", "total_max_attempts": attempts}),
    )


def make_store(config: dict) -> DynamoStore:
    return DynamoStore(_client("dynamodb", config, config["aws"].get("endpoint_url"), 1, 2, 2))


def make_invoker(config: dict) -> LambdaInvoker:
    timeout = int(config["execution"]["function"]["timeout_seconds"]) + 2
    return LambdaInvoker(_client("lambda", config, config["aws"].get("lambda_endpoint_url"), 2, timeout, 1))
