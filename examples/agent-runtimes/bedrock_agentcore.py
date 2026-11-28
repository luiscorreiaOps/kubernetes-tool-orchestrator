"""KTO tools in an agent on Amazon Bedrock AgentCore Runtime (Bedrock Converse).

The runtime receives the user's token (inbound JWT authorization) and forwards
it to KTO through KTOClient. Requires boto3 for the Converse client.
"""
from kto_client import MAX_TOOL_ROUNDS, KTOError


def tool_specs(kto):
    """Meta-tools in Bedrock Converse toolSpec format."""
    return [{"toolSpec": {"name": t["name"], "description": t["description"], "inputSchema": {"json": t["input_schema"]}}} for t in kto.meta_tools()]


def _tool_result(kto, use):
    try:
        output = kto.call(use["name"], use["input"])
        return {"toolResult": {"toolUseId": use["toolUseId"], "content": [{"json": output}]}}
    except KTOError as error:
        return {"toolResult": {"toolUseId": use["toolUseId"], "content": [{"text": str(error)}], "status": "error"}}


def run_turn(bedrock, model_id, messages, kto, system=None):
    """One conversation turn with Bedrock Converse and KTO tools.

    Each toolResult keeps the model's own toolUseId, so parallel tool calls stay
    correlated. Tool errors go back to the model as error results.
    """
    tools = {"tools": tool_specs(kto)}
    for _ in range(MAX_TOOL_ROUNDS):
        request = {"modelId": model_id, "messages": messages, "toolConfig": tools}
        if system:
            request["system"] = [{"text": system}]
        response = bedrock.converse(**request)
        message = response["output"]["message"]
        messages.append(message)
        if response["stopReason"] != "tool_use":
            return message
        uses = [block["toolUse"] for block in message["content"] if "toolUse" in block]
        messages.append({"role": "user", "content": [_tool_result(kto, use) for use in uses]})
    raise KTOError("tool round budget exhausted")
