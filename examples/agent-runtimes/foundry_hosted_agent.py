"""KTO tools in a Microsoft Foundry hosted agent (Responses protocol).

Foundry does not forward the caller's Authorization header to the container.
The application that calls the agent sends the user's token for KTO in an
x-client-* header, which Foundry forwards; this agent passes it to KTO and never
to the model, prompts, or logs. KTO validates it like any other user token.

The model loop uses an OpenAI-compatible Responses client, for example
AIProjectClient(...).get_openai_client().responses. Hosting uses the
azure-ai-agentserver-responses adapter (see main()).
"""
import asyncio
import importlib
import json
import os

from kto_client import MAX_TOOL_ROUNDS, KTOClient, KTOError

# Application-defined names; the x-client- prefix is what Foundry forwards.
TOKEN_HEADER = "x-client-kto-token"
AGENT_HEADER = "x-client-kto-agent-id"
SESSION_HEADER = "x-client-kto-session-id"


def function_tools(kto):
    """Meta-tools in Responses API function-tool format."""
    return [{"type": "function", "name": t["name"], "description": t["description"], "parameters": t["input_schema"]} for t in kto.meta_tools()]


def _field(item, name):
    return item.get(name) if isinstance(item, dict) else getattr(item, name, None)


def _tool_output(kto, call):
    try:
        arguments = json.loads(_field(call, "arguments") or "{}")
    except ValueError:
        return "invalid_arguments: arguments are not valid JSON"
    try:
        return json.dumps(kto.call(_field(call, "name"), arguments))
    except KTOError as error:
        return str(error)


def run_turn(responses, model, conversation, kto, instructions=None):
    """One conversation turn with the Responses API and KTO tools.

    Every function_call_output keeps the model's call_id, so parallel tool
    calls stay correlated. Tool errors go back to the model as the output text.
    """
    tools = function_tools(kto)
    for _ in range(MAX_TOOL_ROUNDS):
        request = {"model": model, "input": conversation, "tools": tools}
        if instructions:
            request["instructions"] = instructions
        response = responses.create(**request)
        calls = [item for item in response.output if _field(item, "type") == "function_call"]
        if not calls:
            return response.output_text
        conversation.extend(response.output)
        for call in calls:
            conversation.append({"type": "function_call_output", "call_id": _field(call, "call_id"), "output": _tool_output(kto, call)})
    raise KTOError("tool round budget exhausted")


def kto_for_request(headers, base_url):
    """A KTOClient for the user behind this request, from the forwarded x-client-* headers."""
    token = headers.get(TOKEN_HEADER)
    if not token:
        raise KTOError("unauthenticated: the caller did not forward the user's KTO token")
    return KTOClient(base_url, token, agent_id=headers.get(AGENT_HEADER), session_id=headers.get(SESSION_HEADER))


def build_app(host, responses, model, base_url, instructions=None):
    """A Responses-protocol host whose handler runs one turn with KTO tools."""
    app = host.ResponsesAgentServerHost()

    @app.response_handler
    async def handler(request, context, _cancellation_signal):
        try:
            kto = kto_for_request(context.client_headers, base_url)
            conversation = [{"role": "user", "content": await context.get_input_text()}]
            text = await asyncio.to_thread(run_turn, responses, model, conversation, kto, instructions)
        except KTOError as error:
            text = "Tool service error: " + str(error)
        return host.TextResponse(context, request, text=text)

    return app


def main(import_module=importlib.import_module, environ=os.environ):
    """Container entry point: listens on port 8088 through the hosting adapter."""
    host = import_module("azure.ai.agentserver.responses")
    projects = import_module("azure.ai.projects")
    identity = import_module("azure.identity")
    project = projects.AIProjectClient(endpoint=environ["FOUNDRY_PROJECT_ENDPOINT"], credential=identity.DefaultAzureCredential())
    app = build_app(host, project.get_openai_client().responses, environ["MODEL_DEPLOYMENT_NAME"], environ["KTO_URL"], environ.get("AGENT_INSTRUCTIONS"))
    app.run()


if __name__ == "__main__":
    main()
