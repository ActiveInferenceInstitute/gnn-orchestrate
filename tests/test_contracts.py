"""Unit contracts for payloads crossing the router/participant boundary.

``contracts.verify_payload`` gates every output a participant emits and every
delivery a router process returns; ``contracts.enabled`` decides whether a
route fires. Both read data produced outside this process, so their rejection
behaviour is the guarantee worth pinning.
"""

import json
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from gnn_orchestrate.contracts import (
    check,
    check_lineage,
    enabled,
    matches,
    shape_matches,
    verify_payload,
)


def matches_workflow_schema(value, schema):
    if "oneOf" in schema:
        return (
            sum(matches_workflow_schema(value, branch) for branch in schema["oneOf"])
            == 1
        )
    if "const" in schema and value != schema["const"]:
        return False
    if "enum" in schema and value not in schema["enum"]:
        return False
    kind = schema.get("type")
    if kind == "object":
        if not isinstance(value, dict):
            return False
        if any(key not in value for key in schema.get("required", ())):
            return False
        properties = schema.get("properties", {})
        additional = schema.get("additionalProperties", True)
        for key, item in value.items():
            if key in properties:
                if not matches_workflow_schema(item, properties[key]):
                    return False
            elif additional is False:
                return False
            elif isinstance(additional, dict) and not matches_workflow_schema(
                item, additional
            ):
                return False
    elif kind == "array":
        if not isinstance(value, list) or len(value) < schema.get("minItems", 0):
            return False
        if "items" in schema and any(
            not matches_workflow_schema(item, schema["items"]) for item in value
        ):
            return False
    elif kind == "string":
        if not isinstance(value, str) or len(value) < schema.get("minLength", 0):
            return False
    elif kind == "integer":
        if type(value) is not int:
            return False
        if value < schema.get("minimum", -float("inf")):
            return False
        if value > schema.get("maximum", float("inf")):
            return False
    elif kind == "number":
        if type(value) not in (int, float):
            return False
        if "exclusiveMinimum" in schema and not value > schema["exclusiveMinimum"]:
            return False
        if value < schema.get("minimum", -float("inf")):
            return False
        if value > schema.get("maximum", float("inf")):
            return False
    return True


class MatchesTest(unittest.TestCase):
    def test_integer_schema_rejects_booleans(self):
        self.assertTrue(matches(3, "integer"))
        self.assertFalse(matches(True, "integer"))
        self.assertFalse(matches(False, "integer"))

    def test_number_schema_rejects_booleans_and_numeric_strings(self):
        self.assertTrue(matches(3, "number"))
        self.assertTrue(matches(3.5, "number"))
        self.assertFalse(matches(True, "number"))
        self.assertFalse(matches("3", "number"))

    def test_unknown_schema_matches_nothing(self):
        self.assertFalse(matches("anything", "date"))
        self.assertFalse(matches(None, ""))


class ShapeTest(unittest.TestCase):
    def test_empty_shape_means_scalar(self):
        self.assertTrue(shape_matches(7, []))
        self.assertTrue(shape_matches("x", []))
        self.assertFalse(shape_matches([], []))
        self.assertFalse(shape_matches([[1]], []))

    def test_nested_shape_requires_every_axis(self):
        self.assertTrue(shape_matches([[1, 2], [3, 4]], [2, 2]))
        self.assertFalse(shape_matches([[1, 2], [3]], [2, 2]))
        self.assertFalse(shape_matches([[1, 2]], [2, 2]))
        self.assertFalse(shape_matches([1, 2, 3], [2]))
        self.assertFalse(shape_matches([[1, 2], [3, [4]]], [2, 2]))

    def test_shape_does_not_leak_between_branches(self):
        # A ragged second branch must not satisfy a uniform declared shape.
        self.assertFalse(shape_matches([[1], [2, 3]], [2, 1]))


class VerifyPayloadTest(unittest.TestCase):
    def test_schema_mismatch_is_refused(self):
        with self.assertRaises(ValueError):
            verify_payload({"schema": "string"}, 3)
        with self.assertRaises(ValueError):
            verify_payload({"schema": "integer"}, True)

    def test_declared_shape_is_enforced(self):
        port = {"schema": "array", "shape": [2, 2]}
        verify_payload(port, [[1, 0], [0, 1]])
        with self.assertRaises(ValueError):
            verify_payload(port, [1, 0, 0, 1])

    def test_items_are_checked_element_wise(self):
        port = {"schema": "array", "items": "integer"}
        verify_payload(port, [1, 2, 3])
        verify_payload(port, [])
        with self.assertRaises(ValueError):
            verify_payload(port, [1, "2"])

    def test_array_payload_must_cover_the_whole_label_alphabet(self):
        port = {"schema": "array", "labels": ["red", "amber", "green"]}
        verify_payload(port, [0.2, 0.3, 0.5])
        with self.assertRaises(ValueError):
            verify_payload(port, [0.5, 0.5])

    def test_integer_category_must_index_the_label_alphabet(self):
        port = {"schema": "integer", "labels": ["red", "amber", "green"]}
        verify_payload(port, 0)
        verify_payload(port, 2)
        for outside in (-1, 3):
            with self.assertRaises(ValueError):
                verify_payload(port, outside)


class EnabledTest(unittest.TestCase):
    def test_absent_condition_enables_everything(self):
        self.assertTrue(enabled({}, None))

    def test_missing_path_or_wrong_container_is_disabled(self):
        condition = {"path": ["when", "ready"], "equals": True}
        self.assertTrue(enabled({"when": {"ready": True}}, condition))
        self.assertFalse(enabled({"when": {}}, condition))
        self.assertFalse(enabled({"when": []}, condition))
        self.assertFalse(enabled({}, condition))

    def test_list_indices_must_be_in_range_integers(self):
        condition = {"path": [0], "equals": "go"}
        self.assertTrue(enabled(["go"], condition))
        self.assertFalse(enabled([], condition))
        self.assertFalse(enabled(["stop"], condition))
        # A boolean is not an index.
        self.assertFalse(enabled([True], {"path": [True], "equals": True}))

    def test_equality_is_on_the_traversed_value_only(self):
        condition = {"path": ["a", "b"], "equals": 2}
        self.assertTrue(enabled({"a": {"b": 2}}, condition))
        self.assertFalse(enabled({"a": {"b": 3}}, condition))
        self.assertFalse(enabled({"a": 2}, condition))


class LineageTest(unittest.TestCase):
    PORTS = {
        "raw": {"direction": "in"},
        "other": {"direction": "in"},
        "score": {"direction": "out"},
    }

    def test_declared_output_over_declared_inputs_is_accepted(self):
        check_lineage({"score": ["raw", "other"]}, self.PORTS)

    def test_undeclared_output_input_or_duplicate_input_is_refused(self):
        for lineage in (
            {"missing": ["raw"]},
            {"score": []},
            {"score": ["raw", "raw"]},
            {"score": ["score"]},
        ):
            with self.assertRaises(ValueError):
                check_lineage(lineage, self.PORTS)

    def test_lineage_must_be_a_map(self):
        with self.assertRaises(ValueError):
            check_lineage([("score", ["raw"])], self.PORTS)


class PackagingTest(unittest.TestCase):
    def test_sdist_includes_documented_material(self):
        root = Path(__file__).resolve().parents[1]
        config = tomllib.loads((root / "pyproject.toml").read_text())
        includes = config["tool"]["hatch"]["build"]["targets"]["sdist"]["include"]
        for path in (
            "skills/README.md",
            ".aii/readiness.json",
            ".github/calendar-release.json",
            ".github/workflows/ci.yml",
            ".github/GNN.md",
            ".github/gnn-pin.json",
        ):
            with self.subTest(path=path):
                self.assertTrue((root / path).is_file())
                self.assertTrue(
                    any(
                        path == entry or path.startswith(entry.rstrip("/") + "/")
                        for entry in includes
                    ),
                    f"sdist include omits {path}",
                )


class WorkflowSchemaTest(unittest.TestCase):
    def test_descriptive_schema_matches_fixture_workflows(self):
        root = Path(__file__).resolve().parents[1]
        schema = json.loads(
            (root / "src/gnn_orchestrate/schemas/workflow.schema.json").read_text()
        )
        self.assertEqual(schema["properties"]["schema"]["const"], "gnn-workflow/v1")
        with patch.object(
            sys, "path", [str(root / "examples" / "acceptance"), *sys.path]
        ):
            from fixtures import beacon_experiment

        workflow = beacon_experiment()
        self.assertTrue(matches_workflow_schema(workflow, schema))
        broken = {key: value for key, value in workflow.items() if key != "initial"}
        self.assertFalse(matches_workflow_schema(broken, schema))
        inline = {
            "schema": "gnn-workflow/v1",
            "topology": "topology.json",
            "adapters": {"review": {"kind": "human"}},
            "initial": [{"source": "seed.x", "payload": "go"}],
            "max_parallel": 1,
        }
        self.assertTrue(matches_workflow_schema(inline, schema))


class CheckTest(unittest.TestCase):
    def test_check_raises_with_the_given_message(self):
        check(True, "unused")
        with self.assertRaisesRegex(ValueError, "missing thing"):
            check(False, "missing thing")


if __name__ == "__main__":
    unittest.main()
