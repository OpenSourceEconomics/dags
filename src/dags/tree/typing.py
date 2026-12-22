"""Type definitions for DAG tree module."""

from collections.abc import Mapping
from typing import Any

from dags._typing import UserFunction, UserValue

# Basic nested structure types
type NestedStructureDict = Mapping[str, Any | NestedStructureDict]  # noqa: PAN002 - leaves are any values; beartype fails on `UserValue` in this union

# Input and output types (same as NestedStructureDict, but make it more specific)
type NestedInputDict = NestedStructureDict
type NestedOutputDict = NestedStructureDict

# Flat dictionaries with qualified names or tree paths
type FlatQNameDict = dict[str, UserValue]  # noqa: IMM001 - `flatten_to_qnames` returns a dict
type FlatTreePathDict = dict[tuple[str, ...], UserValue]  # noqa: IMM001 - `flatten_to_tree_paths` returns a dict

# Function-related types
type NestedFunctionDict = Mapping[str, UserFunction | NestedFunctionDict]
type QNameFunctionDict = dict[str, UserFunction]  # noqa: IMM001 - `get_functions_without_tree_logic` returns a dict
type TreePathFunctionDict = dict[tuple[str, ...], UserFunction]  # noqa: IMM001 - for users who annotate a dict

# Input structure types
type NestedInputStructureDict = Mapping[str, str | NestedInputStructureDict | None]
type QNameInputStructureDict = dict[str, str | None]  # noqa: IMM001 - for users who annotate a dict
type TreePathInputStructureDict = dict[tuple[str, ...], str | None]  # noqa: IMM001 - for users who annotate a dict

# Target types
type NestedTargetDict = Mapping[str, str | NestedTargetDict | None]
type QNameTargetList = list[str]  # noqa: IMM001 - for users who annotate a list
