"""`type` aliases match the types they stand for when annotations are compared.

Do not add "from __future__ import annotations" here -- the tests rely on
annotations being actual alias objects, not strings.
"""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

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

type _Same[T] = T
type _Optional[T] = T | None
type _Pair[K, V] = Mapping[V, K]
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
        (Dag, nx.DiGraph),
        (Dag | None, nx.DiGraph | None),
        (Callable[[FlatQNameDict], int] | None, Callable[[dict[str, Any]], int] | None),
        (_Same[int], int),
        (_Same[_Same[int]], int),
        (_Optional[int], int | None),
        (_Pair[int, str] | None, Mapping[str, int] | None),
    ],
)
def test_alias_has_the_string_of_the_type_it_stands_for(
    alias: Annotation, equivalent: Annotation
) -> None:
    result = ensure_annotations_are_strings({"alias": alias, "equivalent": equivalent})
    assert result["alias"] == result["equivalent"]


def test_alias_that_cannot_be_evaluated_keeps_its_name() -> None:
    result = ensure_annotations_are_strings({"x": _Unresolvable})
    assert result == {"x": "_Unresolvable"}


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


def test_concatenate_functions_rejects_aliases_for_different_types() -> None:
    def data(x: int) -> _Same[int]:
        return x

    def result(data: _Same[str]) -> str:
        return data

    with pytest.raises(AnnotationMismatchError):
        concatenate_functions([data, result], "result", set_annotations=True)
