"""Output format converters for concatenated functions."""

import functools
import inspect
from collections.abc import Callable, Sequence
from typing import overload

from dags._immutables import frozendict
from dags._typing import Annotation, UserFunction
from dags.annotations import get_annotations
from dags.exceptions import DagsError
from dags.signature import forwarder_annotations

type _DictOutput[T] = dict[str, T]  # noqa: IMM001 - `return_type="dict"` gives a dict


def _apply_return_annotation(
    wrapper: UserFunction,
    func: UserFunction,
    return_annotation: Annotation,
) -> None:
    """Apply a new return annotation to a wrapper function.

    The user-described view (parameters from `func`, plus the new
    `return_annotation`) is written to the wrapper's `__signature__`. The
    wrapper's `__annotations__` advertises the `*args, **kwargs` forwarder
    shape — the wrapper accepts anything at the Python level and only
    `func` expects the typed arguments. See `forwarder_annotations` for
    the rationale; `dags.get_annotations` recovers the user view from
    `__signature__`.

    `func` is itself typically a dags wrapper (e.g. the `with_signature`
    output of `concatenate_functions`), so its return annotation lives on
    `__signature__`, not `__annotations__` — read it via
    `dags.get_annotations`.
    """
    signature = inspect.signature(func)
    if "return" in get_annotations(func):
        signature = signature.replace(return_annotation=return_annotation)
    wrapper.__signature__ = signature  # ty: ignore[missing-attribute]
    wrapper.__annotations__ = forwarder_annotations()


def _get_types_of_outputs(func: UserFunction) -> tuple[str, ...]:
    """Get the type of each value in the tuple that a concatenated function returns.

    The return annotation of such a function is a tuple of type strings, which the
    return type of `get_annotations` cannot express.
    """
    return tuple(get_annotations(func)["return"])


def single_output[**P, T, *MixedTupleType](
    func: Callable[P, tuple[T, *MixedTupleType]] | Callable[P, tuple[T, ...]],
    *,
    set_annotations: bool = False,
) -> Callable[P, T]:
    """Convert tuple output to single output; i.e. the first element of the tuple."""

    @functools.wraps(func)
    def wrapper_single_output(*args: P.args, **kwargs: P.kwargs) -> T:
        raw = func(*args, **kwargs)
        return raw[0]

    if set_annotations:
        return_annotation = _get_types_of_outputs(func)[0]
        _apply_return_annotation(wrapper_single_output, func, return_annotation)

    return wrapper_single_output


@overload
def dict_output[**P, T](
    func: Callable[P, tuple[T, ...]],
    *,
    keys: Sequence[str],
    set_annotations: bool = False,
) -> Callable[P, _DictOutput[T]]: ...


@overload
def dict_output[**P, T](
    *, keys: Sequence[str], set_annotations: bool = False
) -> Callable[[Callable[P, tuple[T, ...]]], Callable[P, _DictOutput[T]]]: ...


def dict_output[**P, T](
    func: Callable[P, tuple[T, ...]] | None = None,
    *,
    keys: Sequence[str] | None = None,
    set_annotations: bool = False,
) -> (
    Callable[P, _DictOutput[T]]
    | Callable[[Callable[P, tuple[T, ...]]], Callable[P, _DictOutput[T]]]
):
    """Convert tuple output to dict output."""
    if keys is None:
        raise DagsError(
            "The 'keys' parameter is required for dict_output. Please provide a list "
            "of strings to be used as dictionary keys for the output values."
        )

    def decorator_dict_output(
        func: Callable[P, tuple[T, ...]],
    ) -> Callable[P, _DictOutput[T]]:
        @functools.wraps(func)
        def wrapper_dict_output(*args: P.args, **kwargs: P.kwargs) -> _DictOutput[T]:
            raw = func(*args, **kwargs)
            return dict(zip(keys, raw, strict=True))

        if set_annotations:
            types = _get_types_of_outputs(func)
            return_annotation = dict(zip(keys, types, strict=True))
            _apply_return_annotation(wrapper_dict_output, func, return_annotation)

        return wrapper_dict_output

    if callable(func):
        return decorator_dict_output(func)
    return decorator_dict_output


def _frozendict_output[**P, T](
    func: Callable[P, tuple[T, ...]],
    *,
    keys: tuple[str, ...],
    set_annotations: bool = False,
) -> Callable[P, frozendict[str, T]]:
    """Convert tuple output to `frozendict` output."""

    @functools.wraps(func)
    def wrapper_frozendict_output(
        *args: P.args, **kwargs: P.kwargs
    ) -> frozendict[str, T]:
        raw = func(*args, **kwargs)
        return frozendict(zip(keys, raw, strict=True))

    if set_annotations:
        types = _get_types_of_outputs(func)
        return_annotation = frozendict(zip(keys, types, strict=True))
        _apply_return_annotation(wrapper_frozendict_output, func, return_annotation)

    return wrapper_frozendict_output


def list_output[**P, T](
    func: Callable[P, tuple[T, ...]], *, set_annotations: bool = False
) -> Callable[P, list[T]]:  # noqa: IMM001 - `return_type="list"` gives a list
    """Convert tuple output to list output."""

    @functools.wraps(func)
    def wrapper_list_output(*args: P.args, **kwargs: P.kwargs) -> list[T]:  # noqa: IMM001 - `return_type="list"` gives a list
        raw = func(*args, **kwargs)
        return list(raw)

    if set_annotations:
        return_annotation = list(_get_types_of_outputs(func))
        _apply_return_annotation(wrapper_list_output, func, return_annotation)

    return wrapper_list_output


@overload
def aggregated_output[**P, T](
    func: Callable[P, tuple[T, ...]],
    *,
    aggregator: Callable[[T, T], T],
    set_annotations: bool = False,
    return_annotation: str | None = None,
) -> Callable[P, T]: ...


@overload
def aggregated_output[**P, T](
    *,
    aggregator: Callable[[T, T], T],
    set_annotations: bool = False,
    return_annotation: str | None = None,
) -> Callable[[Callable[P, tuple[T, ...]]], Callable[P, T]]: ...


def aggregated_output[**P, T](
    func: Callable[P, tuple[T, ...]] | None = None,
    *,
    aggregator: Callable[[T, T], T] | None = None,
    set_annotations: bool = False,
    return_annotation: str | None = None,
) -> Callable[P, T] | Callable[[Callable[P, tuple[T, ...]]], Callable[P, T]]:
    """Aggregate tuple output.

    Args:
        func: The function to wrap. If provided, the decorator is applied immediately.
        aggregator: Binary reduction function to combine the output values.
        set_annotations: If True, set the return annotation on the wrapper function.
        return_annotation: The return type annotation to use. Only used when
            set_annotations is True.

    """
    if aggregator is None:
        raise DagsError(
            "The 'aggregator' parameter is required for aggregated_output. Please "
            "provide a function (e.g., sum, max, or a custom function) that will be "
            "used to combine the output values."
        )

    def decorator_aggregated_output(func: Callable[P, tuple[T, ...]]) -> Callable[P, T]:
        @functools.wraps(func)
        def wrapper_aggregated_output(*args: P.args, **kwargs: P.kwargs) -> T:
            raw = func(*args, **kwargs)
            agg = raw[0]
            for entry in raw[1:]:
                agg = aggregator(agg, entry)  # aggregator is assumed not None
            return agg

        if set_annotations and return_annotation is not None:
            _apply_return_annotation(wrapper_aggregated_output, func, return_annotation)

        return wrapper_aggregated_output

    if callable(func):
        return decorator_aggregated_output(func)
    return decorator_aggregated_output
