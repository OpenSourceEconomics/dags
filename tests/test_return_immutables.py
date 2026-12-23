"""`return_immutables=True` freezes the containers dags builds.

Functions that build a container take the flag: dicts become `frozendict`, lists
become tuples, sets become frozensets. Helpers that receive a container return
the same kind of container they were given. The flag needs the built-in
`frozendict`, so it raises below Python 3.15.
"""

import inspect
import sys
from collections.abc import Callable, Mapping
from typing import Any, Literal, assert_type

import pytest

from dags import (
    concatenate_functions,
    get_ancestors,
    get_annotations,
    get_free_arguments,
)
from dags._immutables import frozendict
from dags.annotations import ensure_annotations_are_strings
from dags.exceptions import DagsError
from dags.tree import (
    concatenate_functions_tree,
    create_tree_with_input_types,
    flatten_to_qnames,
    flatten_to_tree_paths,
    functions_without_tree_logic,
    get_functions_without_tree_logic,
    qnames,
    tree_paths,
    unflatten_from_qnames,
    unflatten_from_tree_paths,
)
from dags.tree.typing import NestedInputDict

supports_immutable_returns = pytest.mark.skipif(
    sys.version_info < (3, 15), reason="the built-in frozendict needs Python 3.15"
)


def _income(wage: "float", hours: "float") -> "float":
    return wage * hours


def _tax(income: "float", rate: "float") -> "float":
    return income * rate


def _net(income: "float", tax: "float") -> "float":
    return income - tax


FLAT_FUNCTIONS = {"income": _income, "tax": _tax, "net": _net}
FLAT_INPUTS = {"wage": 10.0, "hours": 2.0, "rate": 0.5}


def _tree_income(wage: "float", hours: "float") -> "float":
    return wage * hours


def _tree_tax(income__amount: "float", rate: "float") -> "float":
    return income__amount * rate


TREE_FUNCTIONS = {"income": {"amount": _tree_income}, "taxes": {"due": _tree_tax}}
TREE_INPUTS = {"income": {"wage": 10.0, "hours": 2.0}, "taxes": {"rate": 0.5}}
TREE_TARGETS = {"income": {"amount": None}, "taxes": {"due": None}}


def _is_frozen_at_every_level(tree: object) -> bool:
    if isinstance(tree, dict):
        return False
    if isinstance(tree, frozendict):
        return all(_is_frozen_at_every_level(v) for v in tree.values())
    return True


FLAGGED_CALLS: dict[str, Callable[[], Any]] = {
    "concatenate_functions": lambda: concatenate_functions(
        FLAT_FUNCTIONS, targets=["net", "tax"], return_immutables=True
    ),
    "get_annotations": lambda: get_annotations(_income, return_immutables=True),
    "get_ancestors": lambda: get_ancestors(
        FLAT_FUNCTIONS, targets="net", return_immutables=True
    ),
    "get_free_arguments": lambda: get_free_arguments(_income, return_immutables=True),
    "concatenate_functions_tree": lambda: concatenate_functions_tree(
        TREE_FUNCTIONS, TREE_INPUTS, TREE_TARGETS, return_immutables=True
    ),
    "get_functions_without_tree_logic": lambda: get_functions_without_tree_logic(
        TREE_FUNCTIONS, top_level_namespace={"income", "taxes"}, return_immutables=True
    ),
    "create_tree_with_input_types": lambda: create_tree_with_input_types(
        TREE_FUNCTIONS, TREE_TARGETS, return_immutables=True
    ),
}


@pytest.mark.skipif(
    sys.version_info >= (3, 15), reason="the built-in frozendict exists"
)
@pytest.mark.parametrize("call", FLAGGED_CALLS.values(), ids=FLAGGED_CALLS.keys())
def test_return_immutables_raises_below_python_315(call: Callable[[], Any]) -> None:
    with pytest.raises(DagsError, match=r"Python 3\.15"):
        call()


@supports_immutable_returns
def test_get_free_arguments_returns_tuple() -> None:
    assert get_free_arguments(_income, return_immutables=True) == ("wage", "hours")


@supports_immutable_returns
@pytest.mark.parametrize("eval_str", [False, True])
def test_get_annotations_returns_frozendict(*, eval_str: bool) -> None:
    result = get_annotations(_income, eval_str=eval_str, return_immutables=True)
    assert type(result) is frozendict


@supports_immutable_returns
def test_get_annotations_leaves_function_annotations_a_dict() -> None:
    get_annotations(_income, return_immutables=True)
    assert type(_income.__annotations__) is dict


@supports_immutable_returns
def test_get_ancestors_returns_frozenset() -> None:
    result = get_ancestors(FLAT_FUNCTIONS, targets="net", return_immutables=True)
    assert result == frozenset({"income", "tax", "wage", "hours", "rate"})


@supports_immutable_returns
@pytest.mark.parametrize(
    ("return_type", "container", "values"),
    [
        ("dict", frozendict, {"net": 10.0, "tax": 10.0}),
        ("list", tuple, (10.0, 10.0)),
        ("tuple", tuple, (10.0, 10.0)),
    ],
)
def test_concatenate_functions_returns_immutable(
    return_type: Literal["tuple", "list", "dict"],
    container: type,
    values: object,
) -> None:
    expected = container(values)
    func = concatenate_functions(
        FLAT_FUNCTIONS,
        targets=["net", "tax"],
        return_type=return_type,
        return_immutables=True,
    )
    result = func(**FLAT_INPUTS)
    assert (type(result), result) == (type(expected), expected)


@supports_immutable_returns
@pytest.mark.parametrize(
    ("return_type", "container", "values"),
    [
        ("dict", frozendict, {"net": "float", "tax": "float"}),
        ("list", tuple, ("float", "float")),
    ],
)
def test_concatenate_functions_return_annotation_is_immutable(
    return_type: Literal["tuple", "list", "dict"],
    container: type,
    values: object,
) -> None:
    expected = container(values)
    func = concatenate_functions(
        FLAT_FUNCTIONS,
        targets=["net", "tax"],
        return_type=return_type,
        set_annotations=True,
        return_immutables=True,
    )
    annotation = inspect.signature(func).return_annotation
    assert (type(annotation), annotation) == (type(expected), expected)


@supports_immutable_returns
def test_get_annotations_keeps_frozendict_return_annotation() -> None:
    func = concatenate_functions(
        FLAT_FUNCTIONS,
        targets=["net", "tax"],
        return_type="dict",
        set_annotations=True,
        return_immutables=True,
    )
    assert get_annotations(func)["return"] == frozendict(
        {"net": "float", "tax": "float"}
    )


@supports_immutable_returns
@pytest.mark.parametrize("input_type", [dict, frozendict])
def test_concatenate_functions_tree_returns_nested_frozendicts(
    input_type: Callable[[Mapping[str, Any]], Mapping[str, Any]],
) -> None:
    func = concatenate_functions_tree(
        TREE_FUNCTIONS, TREE_INPUTS, TREE_TARGETS, return_immutables=True
    )
    inputs = input_type({k: input_type(v) for k, v in TREE_INPUTS.items()})
    assert _is_frozen_at_every_level(func(inputs))


@supports_immutable_returns
def test_concatenate_functions_tree_values_unchanged_by_flag() -> None:
    func = concatenate_functions_tree(
        TREE_FUNCTIONS, TREE_INPUTS, TREE_TARGETS, return_immutables=True
    )
    assert func(TREE_INPUTS) == {"income": {"amount": 20.0}, "taxes": {"due": 10.0}}


@supports_immutable_returns
def test_get_functions_without_tree_logic_returns_frozendict() -> None:
    result = get_functions_without_tree_logic(
        TREE_FUNCTIONS, top_level_namespace={"income", "taxes"}, return_immutables=True
    )
    assert type(result) is frozendict


@supports_immutable_returns
def test_functions_without_tree_logic_returns_frozendict() -> None:
    with pytest.warns(FutureWarning):
        result = functions_without_tree_logic(
            TREE_FUNCTIONS,
            top_level_namespace={"income", "taxes"},
            return_immutables=True,
        )
    assert type(result) is frozendict


@supports_immutable_returns
def test_create_tree_with_input_types_returns_nested_frozendicts() -> None:
    result = create_tree_with_input_types(
        TREE_FUNCTIONS, TREE_TARGETS, return_immutables=True
    )
    assert _is_frozen_at_every_level(result)


NESTED = {"a": {"b": 1, "c": {"d": 2}}, "e": 3}
FLAT_QNAMES = {"a__b": 1, "a__c__d": 2, "e": 3}
FLAT_TREE_PATHS = {("a", "b"): 1, ("a", "c", "d"): 2, ("e",): 3}


def _frozen(tree: Mapping[Any, Any]) -> frozendict[Any, Any]:
    return frozendict(
        {k: _frozen(v) if isinstance(v, Mapping) else v for k, v in tree.items()}
    )


@supports_immutable_returns
@pytest.mark.parametrize(
    "helper", [flatten_to_qnames, flatten_to_tree_paths], ids=["qnames", "tree_paths"]
)
@pytest.mark.parametrize("container", [dict, frozendict])
def test_flatten_follows_top_level_input_type(
    helper: Callable[[Mapping[str, Any]], Mapping[Any, Any]],
    container: type,
) -> None:
    assert type(helper(container(NESTED))) is container


@supports_immutable_returns
@pytest.mark.parametrize(
    ("helper", "flat"),
    [
        (unflatten_from_qnames, FLAT_QNAMES),
        (unflatten_from_tree_paths, FLAT_TREE_PATHS),
    ],
    ids=["qnames", "tree_paths"],
)
def test_unflatten_frozendict_gives_frozendicts_at_every_level(
    helper: Callable[[Mapping[Any, Any]], Mapping[str, Any]],
    flat: Mapping[Any, Any],
) -> None:
    result = helper(frozendict(flat))
    assert (_is_frozen_at_every_level(result), result) == (True, _frozen(NESTED))


@supports_immutable_returns
@pytest.mark.parametrize(
    ("helper", "flat"),
    [
        (unflatten_from_qnames, {"a__b": {"leaf": 1}}),
        (unflatten_from_tree_paths, {("a", "b"): {"leaf": 1}}),
    ],
    ids=["qnames", "tree_paths"],
)
def test_unflatten_frozendict_leaves_leaf_values_alone(
    helper: Callable[[Mapping[Any, Any]], Mapping[str, Any]],
    flat: Mapping[Any, Any],
) -> None:
    assert type(helper(frozendict(flat))["a"]["b"]) is dict


@supports_immutable_returns
@pytest.mark.parametrize(
    "helper", [unflatten_from_qnames, unflatten_from_tree_paths], ids=["q", "t"]
)
def test_unflatten_dict_gives_plain_dicts(
    helper: Callable[[Mapping[Any, Any]], Mapping[str, Any]],
) -> None:
    flat = FLAT_QNAMES if helper is unflatten_from_qnames else FLAT_TREE_PATHS
    assert type(helper(dict(flat))["a"]) is dict


@supports_immutable_returns
@pytest.mark.parametrize(
    ("helper", "expected"),
    [
        (qnames, ["a__b", "a__c__d", "e"]),
        (tree_paths, [("a", "b"), ("a", "c", "d"), ("e",)]),
    ],
    ids=["qnames", "tree_paths"],
)
@pytest.mark.parametrize(
    ("container", "sequence"),
    [(dict, list), (frozendict, tuple)],
    ids=["dict", "frozendict"],
)
def test_key_listing_follows_input_type(
    helper: Callable[[Mapping[str, Any]], Any],
    expected: list[Any],
    container: type,
    sequence: type,
) -> None:
    result = helper(container(NESTED))
    assert (type(result), result) == (sequence, sequence(expected))


@supports_immutable_returns
@pytest.mark.parametrize("container", [dict, frozendict])
def test_ensure_annotations_are_strings_follows_input_type(container: type) -> None:
    result = ensure_annotations_are_strings(container({"x": int, "return": "float"}))
    assert (type(result), result) == (container, {"x": "int", "return": "float"})


@supports_immutable_returns
def test_concatenate_functions_dict_type_is_frozendict_callable() -> None:
    func = concatenate_functions(
        FLAT_FUNCTIONS,
        targets=["net", "tax"],
        return_type="dict",
        return_immutables=True,
    )
    assert_type(func, Callable[..., frozendict[str, Any]])


@supports_immutable_returns
@pytest.mark.parametrize("return_type", ["list", "tuple"])
def test_concatenate_functions_sequence_type_is_tuple_callable(
    return_type: str,
) -> None:
    func = concatenate_functions(
        FLAT_FUNCTIONS,
        targets=["net", "tax"],
        return_type="list" if return_type == "list" else "tuple",
        return_immutables=True,
    )
    assert_type(func, Callable[..., tuple[Any, ...]])


@supports_immutable_returns
def test_concatenate_functions_single_target_type_stays_any() -> None:
    func = concatenate_functions(
        FLAT_FUNCTIONS, targets="net", return_type="dict", return_immutables=True
    )
    assert_type(func, Callable[..., Any])


@supports_immutable_returns
def test_concatenate_functions_tree_type_is_frozendict_callable() -> None:
    func = concatenate_functions_tree(
        TREE_FUNCTIONS, TREE_INPUTS, TREE_TARGETS, return_immutables=True
    )
    assert_type(func, Callable[[NestedInputDict], frozendict[str, Any]])


@supports_immutable_returns
def test_create_tree_with_input_types_type_is_frozendict() -> None:
    result = create_tree_with_input_types(
        TREE_FUNCTIONS, TREE_TARGETS, return_immutables=True
    )
    assert_type(result, frozendict[str, Any])
