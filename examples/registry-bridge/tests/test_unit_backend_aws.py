"""Unit tests of the AWS backend: DynamoDB store and Lambda invoker over fake
boto3 clients (no AWS calls). From examples/registry-bridge:

    python3 -m unittest discover -s tests -p 'test_unit*.py'

boto3 must be importable (requirements-aws.txt).
"""

import base64
import contextlib
import io
import json
import unittest

from support import bridge
from test_unit import base_config

aws = bridge.load_backend("aws")


def quiet():
    return contextlib.redirect_stderr(io.StringIO())


class FakeBotoDynamo:
    """The two DynamoDB client calls the bridge makes, over typed items."""

    def __init__(self, pages=None, item=None):
        self.pages = pages or []
        self.item = item
        self.requests = []

    def get_item(self, **request):
        self.requests.append(request)
        return {"Item": self.item} if self.item is not None else {}

    def query(self, **request):
        self.requests.append(dict(request))
        return self.pages[len(self.requests) - 1]


class DynamoStoreTest(unittest.TestCase):
    def test_consume_ticket_is_conditional(self):
        from unittest.mock import Mock

        class AlreadyConsumed(Exception):
            pass

        client = Mock()
        client.exceptions.ConditionalCheckFailedException = AlreadyConsumed
        store = aws.DynamoStore(client)
        self.assertTrue(store.consume_ticket("tickets", "invocation", 100))
        client.put_item.assert_called_once_with(
            TableName="tickets",
            Item={"id": {"S": "invocation"}, "expires_at": {"N": "160"}},
            ConditionExpression="attribute_not_exists(id)",
        )
        client.put_item.side_effect = AlreadyConsumed()
        self.assertFalse(store.consume_ticket("tickets", "invocation", 100))

    def test_get(self):
        client = FakeBotoDynamo(item={"id": {"S": "a"}, "n": {"N": "2"}, "tags": {"SS": ["y", "x"]}})
        store = aws.DynamoStore(client)
        self.assertEqual(store.get("agents", {"id": "a"}, consistent=False), {"id": "a", "n": 2, "tags": ["x", "y"]})
        self.assertEqual(client.requests, [{"TableName": "agents", "Key": {"id": {"S": "a"}}, "ConsistentRead": False}])
        self.assertIsNone(aws.DynamoStore(FakeBotoDynamo()).get("agents", {"id": "b"}))

    def test_sort_keys_pages(self):
        pages = [
            {"Items": [{"SK": {"S": "RES#a"}}, {"SK": {"N": "1"}}], "LastEvaluatedKey": {"PK": {"S": "p"}, "SK": {"S": "RES#a"}}},
            {"Items": [{"SK": {"S": "RES#b"}}]},
        ]
        client = FakeBotoDynamo(pages)
        self.assertEqual(aws.DynamoStore(client).sort_keys("access", "PK", "USER#u", "SK", "RES#"), {"RES#a", "RES#b"})
        first, second = client.requests
        self.assertEqual(first["ExpressionAttributeValues"], {":v": {"S": "USER#u"}, ":prefix": {"S": "RES#"}})
        self.assertTrue(first["ConsistentRead"])
        self.assertNotIn("ExclusiveStartKey", first)
        self.assertEqual(second["ExclusiveStartKey"], pages[0]["LastEvaluatedKey"])

    def test_sort_keys_page_limit(self):
        pages = [{"Items": [{"SK": {"S": f"RES#{i}"}}], "LastEvaluatedKey": {"SK": {"S": str(i)}}} for i in range(3)]
        with quiet() as err:
            keys = aws.DynamoStore(FakeBotoDynamo(pages)).sort_keys("access", "PK", "u", "SK", "RES#", max_pages=2)
        self.assertEqual(keys, {"RES#0", "RES#1"})
        self.assertIn("access_query_truncated", err.getvalue())

    def test_binary_values(self):
        client = FakeBotoDynamo(item={"id": {"S": "a"}, "blob": {"B": b"\x01\x02"}})
        self.assertEqual(aws.DynamoStore(client).get("t", {"id": "a"}), {"id": "a", "blob": "AQI="})


class FakeLambdaClient:
    def __init__(self):
        self.requests = []

    def invoke(self, **request):
        self.requests.append(request)
        return {"StatusCode": 200, "FunctionError": "Unhandled", "Payload": io.BytesIO(b"x" * (bridge.MAX_RESULT_BYTES + 10))}


class AdapterTest(unittest.TestCase):
    def config(self, mode="gateway"):
        return base_config(aws={"region": "us-east-1", "endpoint_url": "http://127.0.0.1:9", "lambda_endpoint_url": "http://127.0.0.1:9"}, execution={"mode": mode})

    def test_lambda_invoker(self):
        invoker = aws.make_invoker(self.config("function"))
        self.assertEqual(invoker.client.meta.region_name, "us-east-1")
        self.assertEqual(invoker.client.meta.config.read_timeout, 32)
        self.assertEqual(invoker.client.meta.config.retries["total_max_attempts"], 1)  # never retried: tools may write
        invoker.client = FakeLambdaClient()
        status, error, body = invoker({"name": "fn", "qualifier": None}, b"{}", {"tool_name": "a___b"})
        self.assertEqual((status, error, len(body)), (200, "Unhandled", bridge.MAX_RESULT_BYTES + 1))
        invoker({"name": "fn", "qualifier": "live"}, b"{}", {})
        first, second = invoker.client.requests
        context = base64.b64encode(json.dumps({"custom": {"tool_name": "a___b"}}, separators=(",", ":")).encode()).decode()
        self.assertEqual(first, {"FunctionName": "fn", "InvocationType": "RequestResponse", "Payload": b"{}", "ClientContext": context})
        self.assertEqual(second["Qualifier"], "live")

    def test_client_context_limit(self):
        invoker = aws.LambdaInvoker(FakeLambdaClient())
        with self.assertRaises(bridge.Denied) as caught:
            invoker({"name": "fn"}, b"{}", {"args": "x" * 4000})
        self.assertEqual((caught.exception.status, caught.exception.code), (502, "client_context_too_large"))
        self.assertEqual(invoker.client.requests, [])

    def test_build_bridge(self):
        gateway = bridge.build_bridge(self.config())
        self.assertIsNone(gateway.invoker)
        self.assertEqual(gateway.store.client.meta.endpoint_url, "http://127.0.0.1:9")
        self.assertEqual(gateway.upstream_modules, ("botocore", "boto3"))
        self.assertIsInstance(bridge.build_bridge(self.config("function"), store=aws.DynamoStore(FakeBotoDynamo())).invoker, aws.LambdaInvoker)
        invoker = object()
        self.assertIs(bridge.build_bridge(self.config("function"), aws.DynamoStore(FakeBotoDynamo()), invoker).invoker, invoker)


if __name__ == "__main__":
    unittest.main()
