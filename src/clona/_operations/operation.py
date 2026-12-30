"""An operation of the API as a value: the request, and how its answer is read."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from clona._wire import AnswerForm, Request
from clona.models import parse_object_list

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class Operation(Generic[T]):
    """One request, and ``read``, which makes its result of an answer that has ``form``."""

    request: Request
    read: Callable[[Any], T]
    form: AnswerForm = AnswerForm.DATA

    @staticmethod
    def listing(request: Request, name: str, read_item: Callable[[Any], T]) -> Operation[list[T]]:
        """The operation answered with a list under ``name``, of which ``read_item`` reads each item."""
        return Operation(request, lambda data: Operation.read_list(data, name, read_item))

    @staticmethod
    def read_list(data: Mapping[str, Any], name: str, read_item: Callable[[Any], T]) -> list[T]:
        """The list under ``name`` of an answer, each item read by ``read_item``."""
        return [read_item(item) for item in parse_object_list(data, name)]
