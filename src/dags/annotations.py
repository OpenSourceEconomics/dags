"""Utilities for extracting and verifying function annotations."""

import functools
import inspect
import operator
from collections.abc import Mapping
from types import MappingProxyType, UnionType
from typing import (
    Literal,
    TypeAliasType,
    TypeVar,
    Union,
    get_args,
    get_origin,
    overload,
)

from dags._immutables import fail_if_immutables_unavailable, frozendict
from dags._typing import Annotation, UserFunction


@overload
def get_free_arguments(
    func: UserFunction, *, return_immutables: Literal[False] = False
) -> list[str]: ...  # noqa: IMM001 - mutable unless `return_immutables` is set


@overload
def get_free_arguments(
    func: UserFunction, *, return_immutables: Literal[True]
) -> tuple[str, ...]: ...


def get_free_arguments(
    func: UserFunction, *, return_immutables: bool = False
) -> list[str] | tuple[str, ...]:  # noqa: IMM001 - mutable unless `return_immutables` is set
    """Get the names of all free (non-partialled) arguments of a function.

    For regular functions, this returns all parameter names. For partial functions,
    arguments that have been bound via keywords are excluded.

    Args:
        func: The function to inspect.
        return_immutables: If True, return a tuple instead of a list. Requires
            Python 3.15 or later.

    Returns:
    -------
        The argument names that are not bound, as a list (or a tuple if
        `return_immutables` is True).

    Raises:
    ------
        DagsError: If `return_immutables` is True and Python is older than 3.15.

    """
    fail_if_immutables_unavailable(return_immutables=return_immutables)
    arguments = list(inspect.signature(func).parameters)
    if isinstance(func, functools.partial):
        # arguments that are partialled by position are not part of the signature
        # anyways, so they do not need special handling.
        non_free = set(func.keywords)
        arguments = [arg for arg in arguments if arg not in non_free]

    return tuple(arguments) if return_immutables else arguments


@overload
def get_annotations(
    func: UserFunction,
    *,
    eval_str: Literal[False] = False,
    default: str | None = None,
    return_immutables: Literal[False] = False,
) -> dict[str, str]: ...  # noqa: IMM001 - mutable unless `return_immutables` is set


@overload
def get_annotations(
    func: UserFunction,
    *,
    eval_str: Literal[True] = True,
    default: type | None = None,
    return_immutables: Literal[False] = False,
) -> dict[str, type]: ...  # noqa: IMM001 - mutable unless `return_immutables` is set


@overload
def get_annotations(
    func: UserFunction,
    *,
    eval_str: Literal[False] = False,
    default: str | None = None,
    return_immutables: Literal[True],
) -> frozendict[str, str]: ...


@overload
def get_annotations(
    func: UserFunction,
    *,
    eval_str: Literal[True] = True,
    default: type | None = None,
    return_immutables: Literal[True],
) -> frozendict[str, type]: ...


def get_annotations(
    func: UserFunction,
    *,
    eval_str: bool = False,
    default: str | type | None = None,
    return_immutables: bool = False,
) -> dict[str, str] | dict[str, type] | frozendict[str, str] | frozendict[str, type]:  # noqa: IMM001 - mutable unless `return_immutables` is set
    """Thin wrapper around inspect.get_annotations.

    Compared to inspect.get_annotations, this function also handles partialled funcs,
    and it returns annotations for all arguments, not just the ones with annotations.

    Args:
        func: The function to get annotations from.
        eval_str: If True, the string type annotations are evaluated.
        default: The default value to use if an annotation is missing. If None, the
            default value is inspect.Parameter.empty if eval_str is True, otherwise
            "no_annotation_found".
        return_immutables: If True, return a `frozendict` instead of a dict. The
            function's own `__annotations__` stays a dict. Requires Python 3.15 or
            later.

    Returns:
    -------
        A dictionary with the argument names as keys and the type annotations as values.
        The type annotations are strings if eval_str is False, otherwise they are types.

    Raises:
    ------
        DagsError: If `return_immutables` is True and Python is older than 3.15.

    """
    fail_if_immutables_unavailable(return_immutables=return_immutables)
    if default is None:
        default = inspect.Parameter.empty if eval_str else "no_annotation_found"

    if isinstance(func, functools.partial):
        annotations = inspect.get_annotations(func.func, eval_str=eval_str)
    else:
        annotations = inspect.get_annotations(func, eval_str=eval_str)

    free_arguments = get_free_arguments(func)
    annotation_keys = frozenset(k for k in annotations if k != "return")
    signature_params = frozenset(free_arguments)

    if _has_args_kwargs_annotation_mismatch(annotation_keys, signature_params):
        annotations = _get_annotations_from_signature(func, eval_str=eval_str)

    result = {arg: annotations.get(arg, default) for arg in ["return", *free_arguments]}
    return frozendict(result) if return_immutables else result


@overload
def ensure_annotations_are_strings(
    annotations: frozendict[str, Annotation],
) -> frozendict[str, str]: ...


@overload
def ensure_annotations_are_strings(
    annotations: dict[str, Annotation],  # noqa: IMM001 - a dict as input gives a dict
) -> dict[str, str]: ...  # noqa: IMM001 - a dict as input gives a dict


@overload
def ensure_annotations_are_strings(
    annotations: Mapping[str, Annotation],
) -> dict[str, str] | frozendict[str, str]: ...  # noqa: IMM001 - a `frozendict` as input gives a `frozendict`


def ensure_annotations_are_strings(
    annotations: Mapping[str, Annotation],
) -> dict[str, str] | frozendict[str, str]:  # noqa: IMM001 - a `frozendict` as input gives a `frozendict`
    """Ensure all type annotations are strings, converting if necessary.

    In Python 3.14+, annotations may be evaluated at runtime rather than stored
    as strings. This function converts any non-string annotations to their string
    representation. `type` aliases get the representation of the type they stand for,
    so that equivalent annotations compare equal.

    Args:
        annotations: Dictionary of annotation names to their values.

    Returns:
    -------
        Annotations with all values as strings, in the container type of
        `annotations`: a `frozendict` for a `frozendict`, otherwise a dict.

    """
    result = {
        k: v if isinstance(v, str) else _get_str_repr(v) for k, v in annotations.items()
    }
    return frozendict(result) if isinstance(annotations, frozendict) else result


def _get_str_repr(obj: Annotation) -> str:
    expanded = _expand_aliases(obj, enclosing=frozenset())
    return getattr(expanded, "__name__", str(expanded))


def _expand_aliases(
    annotation: Annotation, *, enclosing: frozenset[TypeAliasType]
) -> Annotation:
    """Replace `type` aliases in an annotation by the types they stand for.

    Args:
        annotation: The annotation to expand.
        enclosing: The aliases being expanded. They stay as they are inside their
            own definition, which ends the expansion of recursive aliases.

    Returns:
    -------
        The annotation without aliases, except for recursive ones and those whose
        definition uses a name that is not available at runtime.

    """
    if isinstance(annotation, list):  # The parameters of a `Callable`
        return [_expand_aliases(a, enclosing=enclosing) for a in annotation]

    origin = get_origin(annotation)
    args = get_args(annotation)
    expanded_args = tuple(_expand_aliases(a, enclosing=enclosing) for a in args)

    alias = annotation if isinstance(annotation, TypeAliasType) else origin
    if isinstance(alias, TypeAliasType) and alias not in enclosing:
        try:
            definition = _get_definition(alias, expanded_args)
        except NameError:
            return annotation
        return _expand_aliases(definition, enclosing=enclosing | {alias})

    if isinstance(alias, TypeAliasType) or expanded_args == args:
        return annotation
    if origin in (Union, UnionType):
        return functools.reduce(operator.or_, expanded_args)
    return origin[expanded_args]


def _get_definition(alias: TypeAliasType, args: tuple[Annotation, ...]) -> Annotation:
    """Get the type an alias stands for, with `args` in place of its parameters."""
    definition = alias.__value__
    arguments = dict(zip(alias.__type_params__, args, strict=False))
    if isinstance(definition, TypeVar):
        return arguments.get(definition, definition)
    parameters = getattr(definition, "__parameters__", ())
    if not arguments or not parameters:
        return definition
    filled = definition[tuple(arguments.get(p, p) for p in parameters)]
    if get_origin(filled) is Union:
        # Before Python 3.14, `T | None` gives an `Optional`, not a union like
        # `int | None`.
        return functools.reduce(operator.or_, get_args(filled))
    return filled


def _has_args_kwargs_annotation_mismatch(
    annotation_keys: frozenset[str], signature_params: frozenset[str]
) -> bool:
    """Check if annotations have the args/kwargs mismatch from Python 3.14.

    In Python 3.14, when functools.wraps wraps a non-function object (like
    PolicyFunction in ttsim) and the wrapper defines annotations with ParamSpec
    (*args: P.args, **kwargs: P.kwargs), functools.wraps no longer copies
    __annotations__ from the wrapped object; it uses the wrapper's annotations
    ({'args': 'P.args', 'kwargs': 'P.kwargs'}), which don't match the signature
    parameters that functools.wraps still copies correctly.

    """
    return annotation_keys != signature_params and annotation_keys == {"args", "kwargs"}


def _get_annotations_from_signature(
    func: UserFunction, *, eval_str: bool
) -> MappingProxyType[str, Annotation]:
    """Extract annotations from the function signature.

    This is a fallback for when inspect.get_annotations returns incorrect results:
    the Python 3.14 args/kwargs annotation mismatch, and dags wrappers
    (`with_signature`, `rename_arguments`, the `*_output` converters), which
    advertise the `*args, **kwargs` forwarder shape on `__annotations__` and
    keep the user-described view on `__signature__`.

    """
    sig = inspect.signature(func)
    annotations: dict[str, Annotation] = {}
    for param_name, param in sig.parameters.items():
        if param.annotation != inspect.Parameter.empty:
            annotations[param_name] = _normalise_annotation(
                param.annotation, eval_str=eval_str
            )
    if sig.return_annotation != inspect.Signature.empty:
        annotations["return"] = _normalise_annotation(
            sig.return_annotation, eval_str=eval_str
        )
    return MappingProxyType(annotations)


def _normalise_annotation(annotation: Annotation, *, eval_str: bool) -> Annotation:
    """Normalise a single signature annotation for `get_annotations`.

    With `eval_str=True` the annotation is returned untouched. With
    `eval_str=False` the caller wants strings: bare `type` objects are
    reduced to their `__name__`, but strings and the structured return
    annotations produced by the `*_output` converters (a `tuple` / `list`
    / `dict` / `frozendict` of type strings) are passed through as-is —
    stringifying them would lose their structure.
    """
    if eval_str or isinstance(annotation, (str, tuple, list, dict, frozendict)):
        return annotation
    return _get_str_repr(annotation)
