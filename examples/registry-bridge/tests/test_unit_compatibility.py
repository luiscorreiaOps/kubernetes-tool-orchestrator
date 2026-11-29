"""Compatibility and identity boundaries for configurable runtime registries."""

import unittest

from support import bridge
from test_unit import PUBLISHED_ID, SEARCH_ID, base_config
from test_unit_bridge import BridgeTestCase, quiet


class CompatibilityTest(BridgeTestCase):
    def test_selected_required_and_output_are_intersected_with_access(self):
        self.bridge = self.make(tables={"agents": {
            "tool_ids_path": "selected_tool_ids",
            "additional_tool_ids_paths": ["required_tool_ids", "selected_output_tool_ids"],
        }})
        agent = self.dynamo.tables["agents"]["support-assistant"]
        agent.update(mcp_bindings=[], selected_tool_ids=[SEARCH_ID], required_tool_ids=[PUBLISHED_ID],
                     selected_output_tool_ids=[SEARCH_ID, "ungranted"])
        self.assertEqual(self.tool_ids() & {SEARCH_ID, PUBLISHED_ID, "ungranted"}, {SEARCH_ID, PUBLISHED_ID})
        self.assertEqual(self.bridge._selected_tool_ids(agent, "a"), [SEARCH_ID, PUBLISHED_ID, "ungranted"])
        del agent["required_tool_ids"]
        self.assertNotIn(PUBLISHED_ID, self.tool_ids())

    def test_malformed_and_combined_oversized_lists_fail_closed(self):
        self.bridge = self.make(tables={"agents": {"additional_tool_ids_paths": ["required"]}})
        for value in ("not-a-list", [SEARCH_ID] * bridge.MAX_SELECTED_TOOLS):
            with self.subTest(value=type(value).__name__), quiet():
                self.assertEqual(self.bridge._selected_tool_ids({"tool_ids": [SEARCH_ID], "required": value}, "a"), [])
        self.assertEqual(self.bridge._selected_tool_ids({}, "a"), [])

    def test_invalid_path_config_is_rejected(self):
        for paths in (None, "field", ["x"] * 9, [""], [1]):
            with self.subTest(paths=paths), self.assertRaises(ValueError):
                base_config(tables={"agents": {"additional_tool_ids_paths": paths}})


if __name__ == "__main__":
    unittest.main()
