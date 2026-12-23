"""Support for `return_immutables`: the built-in `frozendict` and its version gate."""

import platform
import sys
from collections.abc import Iterable, Iterator, Mapping

from dags.exceptions import DagsError

if sys.version_info >= (3, 15):
    from builtins import frozendict
else:

    class frozendict[K, V](Mapping[K, V]):  # noqa: N801
        """Stand-in so annotations naming `frozendict` resolve below Python 3.15.

        Never instantiated: `return_immutables=True` raises before any container
        is built, so no value is ever an instance of this class.
        """

        def __init__(
            self,
            items: Mapping[K, V] | Iterable[tuple[K, V]] = (),  # noqa: IMM001 - takes what the built-in takes
        ) -> None:
            raise NotImplementedError

        def __getitem__(self, key: K) -> V:
            raise NotImplementedError

        def __iter__(self) -> Iterator[K]:
            raise NotImplementedError

        def __len__(self) -> int:
            raise NotImplementedError


def fail_if_immutables_unavailable(*, return_immutables: bool) -> None:
    """Raise if `return_immutables` is requested on a Python without `frozendict`.

    Raises:
        DagsError: If `return_immutables` is True and Python is older than 3.15.

    """
    if return_immutables and sys.version_info < (3, 15):
        msg = (
            "`return_immutables=True` needs the built-in `frozendict` of Python 3.15 "
            f"or later; this is Python {platform.python_version()}."
        )
        raise DagsError(msg)
