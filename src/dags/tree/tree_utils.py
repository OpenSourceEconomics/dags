"""Utilities for handling qualified names in nested dictionaries.

The flatten, unflatten and key-listing helpers return the kind of container they
are given: a `frozendict` in gives a `frozendict` (or a tuple of keys) out, any
other mapping gives a dict (or a list of keys), as it always has.
"""

from collections.abc import Mapping
from typing import overload

import flatten_dict as fd
import flatten_dict.reducers
import flatten_dict.splitters

from dags._immutables import frozendict
from dags._typing import UserValue
from dags.tree.typing import FlatQNameDict, FlatTreePathDict, NestedStructureDict

# Constants for qualified names
QNAME_DELIMITER: str = "__"

# Reducers and splitters to flatten/unflatten dicts with qualified names as keys
_qualified_name_reducer = fd.reducers.make_reducer(delimiter=QNAME_DELIMITER)
_qualified_name_splitter = fd.splitters.make_splitter(delimiter=QNAME_DELIMITER)


def qname_from_tree_path(tree_path: tuple[str, ...]) -> str:
    """Convert a tree path to a qualified name.

    Args:
        tree_path: A tuple of strings.

    Returns:
    -------
        A qualified name.
    """
    return QNAME_DELIMITER.join(tree_path)


def tree_path_from_qname(qname: str) -> tuple[str, ...]:
    """Convert a qualified name to a tree path (tuple of strings).

    Args:
        qname: A qualified name.

    Returns:
    -------
        A tree path.
    """
    return tuple(qname.split(QNAME_DELIMITER))


@overload
def flatten_to_qnames(
    nested: frozendict[str, UserValue],
) -> frozendict[str, UserValue]: ...


@overload
def flatten_to_qnames(nested: NestedStructureDict) -> FlatQNameDict: ...


def flatten_to_qnames(
    nested: NestedStructureDict,
) -> FlatQNameDict | frozendict[str, UserValue]:
    """Flatten a nested dictionary to a flat dictionary with qualified names as keys.

    Only the top-level container decides the result type.

    Args:
        nested: A nested dictionary.

    Returns:
    -------
        A flat dictionary with qualified names as keys; a `frozendict` if `nested`
        is one.
    """
    flat = fd.flatten(nested, reducer=_qualified_name_reducer)
    return frozendict(flat) if isinstance(nested, frozendict) else flat


@overload
def qnames(nested: frozendict[str, UserValue]) -> tuple[str, ...]: ...


@overload
def qnames(nested: NestedStructureDict) -> list[str]: ...  # noqa: IMM001 - a `frozendict` as input gives a tuple


def qnames(nested: NestedStructureDict) -> list[str] | tuple[str, ...]:  # noqa: IMM001 - a `frozendict` as input gives a tuple
    """Return the qualified names of the leaves of the nested dictionary.

    Args:
        nested: A nested dictionary.

    Returns:
    -------
        The qualified names; a tuple if `nested` is a `frozendict`, else a list.
    """
    names = list(fd.flatten(nested, reducer=_qualified_name_reducer))
    return tuple(names) if isinstance(nested, frozendict) else names


@overload
def unflatten_from_qnames(
    flat_qnames: frozendict[str, UserValue],
) -> frozendict[str, UserValue]: ...


@overload
def unflatten_from_qnames(
    flat_qnames: Mapping[str, UserValue],
) -> NestedStructureDict: ...


def unflatten_from_qnames(
    flat_qnames: Mapping[str, UserValue],
) -> NestedStructureDict:
    """Return a nested dictionary from a flat dictionary with qualified names as keys.

    Args:
        flat_qnames: A dictionary with qualified names as keys.

    Returns:
    -------
        A nested dictionary. If `flat_qnames` is a `frozendict`, every level the
        unflattening creates is a `frozendict`; leaf values are left as they are.
    """
    nested = fd.unflatten(flat_qnames, splitter=_qualified_name_splitter)
    if isinstance(flat_qnames, frozendict):
        return _freeze_branches(nested, tuple(map(tree_path_from_qname, flat_qnames)))
    return nested


@overload
def flatten_to_tree_paths(
    nested: frozendict[str, UserValue],
) -> frozendict[tuple[str, ...], UserValue]: ...


@overload
def flatten_to_tree_paths(nested: NestedStructureDict) -> FlatTreePathDict: ...


def flatten_to_tree_paths(
    nested: NestedStructureDict,
) -> FlatTreePathDict | frozendict[tuple[str, ...], UserValue]:
    """Flatten a nested dictionary to a flat dictionary with tree paths as keys.

    Only the top-level container decides the result type.

    Args:
        nested: A nested dictionary.

    Returns:
    -------
        A flat dictionary with tree paths as keys; a `frozendict` if `nested` is
        one.
    """
    flat = fd.flatten(nested, reducer="tuple")
    return frozendict(flat) if isinstance(nested, frozendict) else flat


@overload
def tree_paths(nested: frozendict[str, UserValue]) -> tuple[tuple[str, ...], ...]: ...


@overload
def tree_paths(nested: NestedStructureDict) -> list[tuple[str, ...]]: ...  # noqa: IMM001 - a `frozendict` as input gives a tuple


def tree_paths(
    nested: NestedStructureDict,
) -> list[tuple[str, ...]] | tuple[tuple[str, ...], ...]:  # noqa: IMM001 - a `frozendict` as input gives a tuple
    """Return the tree paths of the leaves of the nested dictionary.

    Args:
        nested: A nested dictionary.

    Returns:
    -------
        The tree paths; a tuple if `nested` is a `frozendict`, else a list.
    """
    paths = list(fd.flatten(nested, reducer="tuple"))
    return tuple(paths) if isinstance(nested, frozendict) else paths


@overload
def unflatten_from_tree_paths(
    flat_tree_paths: frozendict[tuple[str, ...], UserValue],
) -> frozendict[str, UserValue]: ...


@overload
def unflatten_from_tree_paths(
    flat_tree_paths: Mapping[tuple[str, ...], UserValue],
) -> NestedStructureDict: ...


def unflatten_from_tree_paths(
    flat_tree_paths: Mapping[tuple[str, ...], UserValue],
) -> NestedStructureDict:
    """Return a nested dictionary from a flat dictionary with tree paths as keys.

    Args:
        flat_tree_paths: A flat dictionary with tree paths (tuples) as keys.

    Returns:
    -------
        A nested dictionary. If `flat_tree_paths` is a `frozendict`, every level the
        unflattening creates is a `frozendict`; leaf values are left as they are.
    """
    nested = fd.unflatten(flat_tree_paths, splitter="tuple")
    if isinstance(flat_tree_paths, frozendict):
        return _freeze_branches(nested, tuple(flat_tree_paths))
    return nested


def _freeze_branches(
    nested: NestedStructureDict, leaf_paths: tuple[tuple[str, ...], ...]
) -> frozendict[str, UserValue]:
    """Turn every level of `nested` that leads to a leaf path into a `frozendict`.

    Leaves are told apart from branches by their paths, so a leaf value that is
    itself a dict stays a dict.
    """
    branch_paths = {
        path[:depth] for path in leaf_paths for depth in range(1, len(path))
    }

    def freeze(
        node: NestedStructureDict, prefix: tuple[str, ...]
    ) -> frozendict[str, UserValue]:
        return frozendict(
            {
                key: freeze(value, (*prefix, key))
                if (*prefix, key) in branch_paths
                else value
                for key, value in node.items()
            }
        )

    return freeze(nested, ())
