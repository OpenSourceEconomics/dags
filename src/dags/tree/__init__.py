"""Module for handling DAG trees with nested dictionaries and qualified names."""

import warnings
from collections.abc import Set as AbstractSet
from typing import Literal, overload

from dags._immutables import frozendict
from dags._typing import UserFunction, UserValue
from dags.tree.dag_tree import (
    concatenate_functions_tree,
    create_dag_tree,
    create_tree_with_input_types,
    get_functions_without_tree_logic,
    get_one_function_without_tree_logic,
)
from dags.tree.tree_utils import (
    QNAME_DELIMITER,
    flatten_to_qnames,
    flatten_to_tree_paths,
    qname_from_tree_path,
    qnames,
    tree_path_from_qname,
    tree_paths,
    unflatten_from_qnames,
    unflatten_from_tree_paths,
)
from dags.tree.typing import NestedFunctionDict, QNameFunctionDict
from dags.tree.validation import (
    fail_if_paths_are_invalid as _fail_if_paths_are_invalid,
)


def one_function_without_tree_logic(
    function: UserFunction,
    tree_path: tuple[str, ...],
    top_level_namespace: AbstractSet[str],
) -> UserFunction:
    """Deprecated: Use get_one_function_without_tree_logic instead."""
    warnings.warn(
        message="'one_function_without_tree_logic' is deprecated in favor of "
        "'get_one_function_without_tree_logic'.\n"
        "Update the package calling it to a version released after 15 March 2026.",
        category=FutureWarning,
        stacklevel=2,
    )
    return get_one_function_without_tree_logic(
        function=function,
        tree_path=tree_path,
        top_level_namespace=top_level_namespace,
    )


@overload
def functions_without_tree_logic(
    functions: NestedFunctionDict,
    top_level_namespace: AbstractSet[str],
    *,
    return_immutables: Literal[False] = False,
) -> QNameFunctionDict: ...


@overload
def functions_without_tree_logic(
    functions: NestedFunctionDict,
    top_level_namespace: AbstractSet[str],
    *,
    return_immutables: Literal[True],
) -> frozendict[str, UserFunction]: ...


def functions_without_tree_logic(
    functions: NestedFunctionDict,
    top_level_namespace: AbstractSet[str],
    *,
    return_immutables: bool = False,
) -> QNameFunctionDict | frozendict[str, UserFunction]:
    """Deprecated: Use get_functions_without_tree_logic instead."""
    warnings.warn(
        message="'functions_without_tree_logic' is deprecated in favor of "
        "'get_functions_without_tree_logic'.\n"
        "Update the package calling it to a version released after 15 March 2026.",
        category=FutureWarning,
        stacklevel=2,
    )
    return get_functions_without_tree_logic(
        functions=functions,
        top_level_namespace=top_level_namespace,
        return_immutables=return_immutables,
    )


def fail_if_paths_are_invalid(
    *args: UserValue,
    **kwargs: UserValue,
) -> None:
    """Deprecated: Use dags.tree.validation.fail_if_paths_are_invalid instead."""
    warnings.warn(
        message="Calling 'fail_if_paths_are_invalid' from the dags.tree namespace "
        "directly is deprecated.\n"
        "Update the package calling it to a version released after 15 March 2026.",
        category=FutureWarning,
        stacklevel=2,
    )
    _fail_if_paths_are_invalid(*args, **kwargs)


__all__ = [
    "QNAME_DELIMITER",
    "concatenate_functions_tree",
    "create_dag_tree",
    "create_tree_with_input_types",
    "fail_if_paths_are_invalid",
    "flatten_to_qnames",
    "flatten_to_tree_paths",
    "functions_without_tree_logic",
    "get_functions_without_tree_logic",
    "get_one_function_without_tree_logic",
    "one_function_without_tree_logic",
    "qname_from_tree_path",
    "qnames",
    "tree_path_from_qname",
    "tree_paths",
    "unflatten_from_qnames",
    "unflatten_from_tree_paths",
]
