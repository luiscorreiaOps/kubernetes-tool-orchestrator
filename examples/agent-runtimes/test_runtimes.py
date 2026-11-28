"""Unit tests for the runtime loops with fake model clients, a fake KTO, and a fake hosting adapter."""
import asyncio
import importlib
import json
import os
import runpy
import sys
import types
import unittest
from unittest import mock

import bedrock_agentcore
import foundry_hosted_agent
from kto_client import KTOError

TOOLS = [{"name": "tool_orchestrator_execute_tool", "description": "Run a tool", "input_schema": {"type": "object"}}]


class FakeKTO:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def meta_tools(self):
        return TOOLS

    def call(self, name, arguments):
        self.calls.append((name, arguments))
        if self.fail:
            raise KTOError("forbidden: not bound")
        return {"ok": arguments}


class FakeBedrock:
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def converse(self, **request):
        self.requests.append(request)
        return self.responses.pop(0)


def converse_reply(stop, content):
    return {"stopReason": stop, "output": {"message": {"role": "assistant", "content": content}}}


class BedrockTest(unittest.TestCase):
    def test_tool_specs(self):
        self.assertEqual(bedrock_agentcore.tool_specs(FakeKTO()), [{"toolSpec": {"name": "tool_orchestrator_execute_tool", "description": "Run a tool", "inputSchema": {"json": {"type": "object"}}}}])

    def test_tool_round_then_answer(self):
        use = {"toolUse": {"toolUseId": "u1", "name": "tool_orchestrator_execute_tool", "input": {"tool_id": "x"}}}
        bedrock = FakeBedrock([converse_reply("tool_use", [{"text": "calling"}, use]), converse_reply("end_turn", [{"text": "done"}])])
        messages = [{"role": "user", "content": [{"text": "hi"}]}]
        answer = bedrock_agentcore.run_turn(bedrock, "model", messages, FakeKTO(), system="be brief")
        self.assertEqual(answer["content"], [{"text": "done"}])
        self.assertEqual(messages[2]["content"], [{"toolResult": {"toolUseId": "u1", "content": [{"json": {"ok": {"tool_id": "x"}}}]}}])
        self.assertEqual(bedrock.requests[0]["system"], [{"text": "be brief"}])

    def test_tool_error_goes_back_to_the_model(self):
        use = {"toolUse": {"toolUseId": "u1", "name": "tool_orchestrator_execute_tool", "input": {}}}
        bedrock = FakeBedrock([converse_reply("tool_use", [use]), converse_reply("end_turn", [])])
        messages = []
        bedrock_agentcore.run_turn(bedrock, "model", messages, FakeKTO(fail=True))
        self.assertEqual(messages[1]["content"][0]["toolResult"]["status"], "error")
        self.assertNotIn("system", bedrock.requests[0])

    def test_round_budget(self):
        use = {"toolUse": {"toolUseId": "u", "name": "n", "input": {}}}
        bedrock = FakeBedrock([converse_reply("tool_use", [use])] * bedrock_agentcore.MAX_TOOL_ROUNDS)
        with self.assertRaisesRegex(KTOError, "budget"):
            bedrock_agentcore.run_turn(bedrock, "model", [], FakeKTO())


class FakeResponses:
    def __init__(self, replies):
        self.replies = list(replies)
        self.requests = []

    def create(self, **request):
        self.requests.append({**request, "input": list(request["input"])})
        return self.replies.pop(0)


def response(output, text=""):
    return types.SimpleNamespace(output=output, output_text=text)


def function_call(call_id, arguments, as_object=False):
    item = {"type": "function_call", "call_id": call_id, "name": "tool_orchestrator_execute_tool", "arguments": arguments}
    return types.SimpleNamespace(**item) if as_object else item


class FoundryLoopTest(unittest.TestCase):
    def test_function_tools(self):
        self.assertEqual(foundry_hosted_agent.function_tools(FakeKTO()), [{"type": "function", "name": "tool_orchestrator_execute_tool", "description": "Run a tool", "parameters": {"type": "object"}}])

    def test_parallel_calls_keep_call_ids(self):
        calls = [function_call("c1", '{"tool_id": "a"}'), function_call("c2", "", as_object=True), {"type": "reasoning"}]
        client = FakeResponses([response(calls), response([{"type": "message"}], "done")])
        conversation = [{"role": "user", "content": "hi"}]
        self.assertEqual(foundry_hosted_agent.run_turn(client, "model", conversation, FakeKTO(), instructions="be brief"), "done")
        outputs = [item for item in conversation if isinstance(item, dict) and item.get("type") == "function_call_output"]
        self.assertEqual(outputs, [
            {"type": "function_call_output", "call_id": "c1", "output": json.dumps({"ok": {"tool_id": "a"}})},
            {"type": "function_call_output", "call_id": "c2", "output": json.dumps({"ok": {}})},
        ])
        self.assertEqual(client.requests[0]["instructions"], "be brief")
        self.assertEqual(len(client.requests[1]["input"]), 1 + len(calls) + 2)

    def test_errors_go_back_to_the_model(self):
        client = FakeResponses([response([function_call("c1", "{bad"), function_call("c2", "{}")]), response([], "sorry")])
        conversation = []
        foundry_hosted_agent.run_turn(client, "model", conversation, FakeKTO(fail=True))
        outputs = [item["output"] for item in conversation if item.get("type") == "function_call_output"]
        self.assertEqual(outputs, ["invalid_arguments: arguments are not valid JSON", "forbidden: not bound"])
        self.assertNotIn("instructions", client.requests[0])

    def test_round_budget(self):
        client = FakeResponses([response([function_call("c", "{}")])] * foundry_hosted_agent.MAX_TOOL_ROUNDS)
        with self.assertRaisesRegex(KTOError, "budget"):
            foundry_hosted_agent.run_turn(client, "model", [], FakeKTO())


class FakeHost:
    """Stands in for azure.ai.agentserver.responses."""

    class ResponsesAgentServerHost:
        def __init__(self):
            self.handler = None
            self.ran = False

        def response_handler(self, handler):
            self.handler = handler
            return handler

        def run(self):
            self.ran = True

    class TextResponse:
        def __init__(self, context, request, text):
            self.context, self.request, self.text = context, request, text


class FakeContext:
    def __init__(self, headers):
        self.client_headers = headers

    async def get_input_text(self):
        return "summarize refunds"


class FoundryHostTest(unittest.TestCase):
    def handle(self, headers, responses):
        app = foundry_hosted_agent.build_app(FakeHost, responses, "model", "http://kto.internal:8080", "be brief")
        return asyncio.run(app.handler({"input": "x"}, FakeContext(headers), asyncio.Event()))

    def test_kto_for_request(self):
        kto = foundry_hosted_agent.kto_for_request({"x-client-kto-token": "t", "x-client-kto-agent-id": "sales", "x-client-kto-session-id": "s"}, "http://kto")
        self.assertEqual(kto.headers["Authorization"], "Bearer t")
        self.assertEqual(kto.headers["X-Product-Agent-ID"], "sales")
        with self.assertRaisesRegex(KTOError, "unauthenticated"):
            foundry_hosted_agent.kto_for_request({}, "http://kto")

    def test_handler_runs_a_turn_with_the_forwarded_token(self):
        seen = []
        original = foundry_hosted_agent.run_turn
        foundry_hosted_agent.run_turn = lambda responses, model, conversation, kto, instructions: seen.append((model, conversation, kto.headers["Authorization"], instructions)) or "answer"
        try:
            result = self.handle({"x-client-kto-token": "user-token"}, object())
        finally:
            foundry_hosted_agent.run_turn = original
        self.assertEqual(result.text, "answer")
        self.assertEqual(seen, [("model", [{"role": "user", "content": "summarize refunds"}], "Bearer user-token", "be brief")])

    def test_handler_without_token_answers_with_an_error(self):
        self.assertEqual(self.handle({}, object()).text, "Tool service error: unauthenticated: the caller did not forward the user's KTO token")

    def test_main_wires_project_client_and_host(self):
        created = {}

        class Project:
            def __init__(self, endpoint, credential):
                created["endpoint"], created["credential"] = endpoint, credential

            def get_openai_client(self):
                return types.SimpleNamespace(responses="responses-client")

        modules = {
            "azure.ai.agentserver.responses": FakeHost,
            "azure.ai.projects": types.SimpleNamespace(AIProjectClient=Project),
            "azure.identity": types.SimpleNamespace(DefaultAzureCredential=lambda: "credential"),
        }
        apps = []
        original = foundry_hosted_agent.build_app
        foundry_hosted_agent.build_app = lambda *args: apps.append(args) or original(*args)
        try:
            foundry_hosted_agent.main(modules.__getitem__, {"FOUNDRY_PROJECT_ENDPOINT": "https://p", "MODEL_DEPLOYMENT_NAME": "m", "KTO_URL": "http://kto"})
        finally:
            foundry_hosted_agent.build_app = original
        self.assertEqual(created, {"endpoint": "https://p", "credential": "credential"})
        self.assertEqual(apps[0], (FakeHost, "responses-client", "m", "http://kto", None))

    def test_script_entry_point(self):
        modules = {
            "azure.ai.agentserver.responses": FakeHost,
            "azure.ai.projects": types.SimpleNamespace(AIProjectClient=lambda endpoint, credential: types.SimpleNamespace(get_openai_client=lambda: types.SimpleNamespace(responses=None))),
            "azure.identity": types.SimpleNamespace(DefaultAzureCredential=lambda: None),
        }
        environ = {"FOUNDRY_PROJECT_ENDPOINT": "https://p", "MODEL_DEPLOYMENT_NAME": "m", "KTO_URL": "http://kto"}
        real = importlib.import_module
        with mock.patch.object(importlib, "import_module", lambda name: modules.get(name) or real(name)), mock.patch.dict(os.environ, environ):
            runpy.run_path(foundry_hosted_agent.__file__, run_name="__main__")
        self.assertIn("kto_client", sys.modules)


if __name__ == "__main__":
    unittest.main()
