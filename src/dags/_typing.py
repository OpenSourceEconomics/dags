"""Names for the types that dags cannot know because its users choose them."""

from collections.abc import Callable
from typing import Any

import networkx as nx

type UserFunction = Callable[..., Any]  # noqa: PAN002 - users combine any functions
type UserValue = Any  # noqa: PAN002 - whatever users' functions take and return
type SortKey = Callable[[str], Any]  # noqa: PAN002 - any values that can be ordered
type Annotation = Any  # noqa: PAN002 - Python allows any object as an annotation

# `DiGraph` takes a type argument in its stubs, but not when the program runs.
type Dag = nx.DiGraph  # ty: ignore[missing-type-argument]
