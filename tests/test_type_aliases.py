"""When annotations are compared, the `type` aliases of dags match what they stand for.

The aliases of other packages are told apart by their names.

Do not add "from __future__ import annotations" here -- the tests rely on
annotations being actual alias objects, not strings.
"""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, TypeGuard

import networkx as nx
import pytest

from dags import concatenate_functions
from dags._typing import Annotation, Dag
from dags.annotations import ensure_annotations_are_strings
from dags.exceptions import AnnotationMismatchError
from dags.tree.typing import (
    FlatQNameDict,
    NestedFunctionDict,
    NestedInputDict,
    NestedOutputDict,
    NestedStructureDict,
    NestedTargetDict,
)

if TYPE_CHECKING:
    from decimal import Decimal

# Two roles of the same type, as projects that use dags define them.
type _State = float
type _Action = float
type _Tree = NestedInputDict
type _Optional[T] = T | None
type _Unresolvable = Decimal


@pytest.mark.parametrize(
    ("alias", "equivalent"),
    [
        (NestedInputDict, NestedOutputDict),
        (NestedInputDict, NestedStructureDict),
        (NestedInputDict, Mapping[str, Any]),
        (NestedFunctionDict, Mapping[str, Any]),
        (NestedTargetDict, Mapping[str, Any]),
        (NestedInputDict | None, NestedOutputDict | None),
        (FlatQNameDict, dict[str, Any]),
        (FlatQNameDict | None, dict[str, Any] | None),
        (list[FlatQNameDict] | None, list[dict[str, Any]] | None),
        (list[FlatQNameDict], list[dict[str, Any]]),
        (TypeGuard[NestedInputDict], TypeGuard[Mapping[str, Any]]),
        (TypeGuard[NestedInputDict] | None, TypeGuard[NestedOutputDict] | None),
        (Dag, nx.DiGraph),
        (Dag | None, nx.DiGraph | None),
        (Callable[[FlatQNameDict], int] | None, Callable[[dict[str, Any]], int] | None),
    ],
)
def test_alias_has_the_string_of_the_type_it_stands_for(
    alias: Annotation, equivalent: Annotation
) -> None:
    result = ensure_annotations_are_strings({"alias": alias, "equivalent": equivalent})
    assert result["alias"] == result["equivalent"]


@pytest.mark.parametrize(
    ("alias", "expected"),
    [
        (_State, "_State"),
        (_Action, "_Action"),
        (_Tree, "_Tree"),
        (_Optional[int], "_Optional"),
        (_Unresolvable, "_Unresolvable"),
    ],
)
def test_alias_of_another_package_keeps_its_name(
    alias: Annotation, expected: str
) -> None:
    result = ensure_annotations_are_strings({"x": alias})
    assert result == {"x": expected}


def test_alias_without_a_module_keeps_its_name() -> None:
    namespace: dict[str, Any] = {"__name__": None}
    exec("type _Dynamic = float", namespace)  # noqa: S102 - defines the alias
    alias = namespace["_Dynamic"]
    assert alias.__module__ is None
    assert ensure_annotations_are_strings({"x": alias}) == {"x": "_Dynamic"}


def test_concatenate_functions_accepts_type_guard_for_a_tree() -> None:
    def is_tree(x: object) -> TypeGuard[NestedInputDict]:
        return isinstance(x, Mapping)

    func = concatenate_functions([is_tree], "is_tree", set_annotations=True)
    assert func(x={})


def test_concatenate_functions_accepts_equivalent_aliases() -> None:
    def data(x: int) -> NestedOutputDict:
        return {"a": x}

    def result(data: NestedInputDict) -> int:
        return len(data)

    func = concatenate_functions([data, result], "result", set_annotations=True)
    assert func(x=1) == 1


def test_concatenate_functions_accepts_alias_and_the_type_it_stands_for() -> None:
    def graph() -> Dag:
        return nx.DiGraph([("a", "b")])

    def result(graph: nx.DiGraph) -> int:  # ty: ignore[missing-type-argument]
        return len(graph)

    func = concatenate_functions([graph, result], "result", set_annotations=True)
    assert func() == 2


def test_concatenate_functions_tells_aliases_of_another_package_apart() -> None:
    def data(x: int) -> _State:
        return x

    def result(data: _Action) -> float:
        return data

    with pytest.raises(AnnotationMismatchError, match="'data: _Action'"):
        concatenate_functions([data, result], "result", set_annotations=True)
