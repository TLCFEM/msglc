#  Copyright (C) 2024-2026 Theodore Chang
#
#  This program is free software: you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

from array import array
from collections import deque
from collections.abc import Mapping
from typing import TYPE_CHECKING, cast

from .config import config

if TYPE_CHECKING:
    from collections.abc import Callable
    from tempfile import TemporaryFile

    from .codec import LazyCodec
    from .config import BufferWriter

try:
    import numpy  # type: ignore

    ndarray = numpy.ndarray  # type: ignore
except ImportError:
    ndarray = list  # type: ignore


def _group_starts(
    starts: array, final_end: int, threshold: int
) -> list[tuple[int, int, int]]:
    groups: list[tuple[int, int, int]] = []

    count: int = len(starts)
    if count == 0:
        return groups

    group_size: int = 0
    group_start: int = starts[0]

    for i in range(count):
        group_size += 1
        group_end: int = starts[i + 1] if i + 1 < count else final_end
        if group_end >= group_start + threshold:
            groups.append((group_size, group_start, group_end))
            group_start = group_end
            group_size = 0

    if group_size:
        groups.append((group_size, group_start, final_end))

    return groups


def _drain(obj):
    while obj:
        yield obj.popleft()


def _flexible_yield(obj):
    return _drain(obj) if isinstance(obj, deque) else iter(obj)


class TOC:
    # noinspection PyTypeChecker
    def __init__(
        self,
        *,
        packer: LazyCodec,
        buffer: BufferWriter | TemporaryFile,
        transform: Callable = None,
    ):
        self._buffer: BufferWriter | TemporaryFile = buffer
        self._packer: LazyCodec = packer
        self._initial_pos = self._buffer.tell()
        self._pos: int = 0
        self._in_numpy_array: bool = False

        def plain_forward(obj):
            return obj

        self._transform: Callable = transform or plain_forward

        from .reader import LazyDict, LazyList, LazyReader

        self._lazy_dict = LazyDict
        self._lazy_list = LazyList
        self._lazy_reader = LazyReader

        self._trivial_size: int = config.trivial_size
        self._small_obj_threshold: int = config.small_obj_optimization_threshold
        self._numpy_encoder: bool = config.numpy_encoder
        self._numpy_fast_int_pack: bool = config.numpy_fast_int_pack

    def _pack(self, obj) -> tuple:
        if isinstance(obj, self._lazy_reader):
            obj = obj.unwrap()

        t = type(obj)

        if t is int or t is float or t is str or t is bool or t is bytes or obj is None:
            start_pos = self._pos
            data = self._packer.encode(obj)
            self._buffer.write(data)
            self._pos += len(data)
            return (
                None,
                [start_pos, self._pos],
                self._pos <= start_pos + self._trivial_size,
            )

        if not isinstance(
            obj,
            (self._lazy_dict, self._lazy_list, Mapping, list, set, tuple, ndarray),
        ):
            start_pos = self._pos
            data = self._packer.encode(obj)
            self._buffer.write(data)
            self._pos += len(data)
            return (
                None,
                [start_pos, self._pos],
                self._pos <= start_pos + self._trivial_size,
            )

        numpy_level: bool = False

        if isinstance(obj, tuple):
            obj = list(obj)
        elif isinstance(obj, set):
            obj = sorted(obj)
        elif ndarray is not list and isinstance(obj, ndarray):
            obj = cast(ndarray, obj)

            if self._numpy_encoder:
                start_pos = self._pos
                data = self._packer.encode(obj.dumps())
                self._buffer.write(data)
                self._pos += len(data)
                return (
                    None,
                    [start_pos, self._pos],
                    self._pos <= start_pos + self._trivial_size,
                )

            if obj.ndim == 0:
                return self._pack(obj.tolist())

            obj = obj.tolist()

            numpy_level = True
            self._in_numpy_array = True

        start_pos = self._pos

        obj_len: int
        obj_toc: dict | list
        all_small_obj: bool
        if isinstance(obj, (self._lazy_dict, Mapping)):
            if type(obj) in (self._lazy_dict, dict):
                obj_len = len(obj)
                gen_obj = self._transform(obj.items())
            else:
                obj_len = len(deque_obj := deque(self._transform(obj.items())))
                gen_obj = deque_obj

            data = self._packer.write_map_header(obj_len)
            self._buffer.write(data)
            self._pos += len(data)
            obj_toc = {}
            for k, v in _flexible_yield(gen_obj):
                data = self._packer.encode(k)
                self._buffer.write(data)
                self._pos += len(data)
                obj_toc[k] = self._pack(v)
            all_small_obj = all(v[2] for v in cast(dict, obj_toc).values())
        elif isinstance(obj, (self._lazy_list, list)):
            if type(obj) not in (self._lazy_list, list):
                obj = deque(obj)

            obj_len = len(obj)
            data = self._packer.write_array_header(obj_len)
            self._buffer.write(data)
            self._pos += len(data)

            if (
                self._in_numpy_array
                and obj_len > 0
                and (
                    isinstance(obj[0], float)
                    or (self._numpy_fast_int_pack and isinstance(obj[0], int))
                )
            ):
                list_start: int = self._pos

                first_item_size: int | None = None
                uniform_item_size: bool = True
                for v in _flexible_yield(obj):
                    encoded = self._packer.encode(v)
                    if first_item_size is None:
                        first_item_size = len(encoded)
                    elif len(encoded) != first_item_size:
                        uniform_item_size = False
                    self._buffer.write(encoded)
                    self._pos += len(encoded)

                if self._pos < start_pos + self._small_obj_threshold:
                    if numpy_level:
                        self._in_numpy_array = False
                    return (
                        None,
                        [start_pos, self._pos],
                        self._pos <= start_pos + self._trivial_size,
                    )

                total_items: int = obj_len
                item_size: int = first_item_size or 0
                if (
                    uniform_item_size
                    and item_size > 0
                    and item_size * total_items == self._pos - list_start
                ):
                    if item_size > self._trivial_size:
                        numpy_items: list = [
                            (
                                None,
                                [
                                    list_start + index * item_size,
                                    list_start + (index + 1) * item_size,
                                ],
                                False,
                            )
                            for index in range(total_items)
                        ]
                        if numpy_level:
                            self._in_numpy_array = False
                        return numpy_items, [start_pos, self._pos], False

                    group_size: int = min(
                        total_items,
                        max(
                            1, (self._small_obj_threshold + item_size - 1) // item_size
                        ),
                    )
                    numpy_groups: list = []
                    current_pos: int = list_start
                    while total_items != 0:
                        current_block: int = min(group_size, total_items)
                        numpy_groups.append(
                            (
                                current_block,
                                current_pos,
                                current_pos + current_block * item_size,
                            )
                        )
                        current_pos += current_block * item_size
                        total_items -= current_block

                    assert current_pos == self._pos

                    if numpy_level:
                        self._in_numpy_array = False
                    return (
                        (None, numpy_groups, False)
                        if len(numpy_groups) > 1
                        else (
                            None,
                            [start_pos, self._pos],
                            self._pos <= start_pos + self._trivial_size,
                        )
                    )

                # size mismatch, discard encoded data and fall back to plain encoder
                self._buffer.seek(self._initial_pos + list_start)
                self._pos = list_start

            starts: array = array("Q")
            non_trivial: dict[int, tuple] = {}
            for index, v in enumerate(_flexible_yield(self._transform(obj))):
                starts.append(self._pos)
                node = self._pack(v)
                if not node[2]:
                    non_trivial[index] = node

            if self._pos < start_pos + self._small_obj_threshold:
                if numpy_level:
                    self._in_numpy_array = False
                return (
                    None,
                    [start_pos, self._pos],
                    self._pos <= start_pos + self._trivial_size,
                )

            if non_trivial:
                count: int = len(starts)
                obj_toc = [
                    non_trivial[i]
                    if i in non_trivial
                    else (
                        None,
                        [starts[i], starts[i + 1] if i + 1 < count else self._pos],
                        True,
                    )
                    for i in range(count)
                ]
                if numpy_level:
                    self._in_numpy_array = False
                return obj_toc, [start_pos, self._pos], False

            groups = _group_starts(starts, self._pos, self._small_obj_threshold)

            if numpy_level:
                self._in_numpy_array = False
            return (
                (None, groups, False)
                if len(groups) > 1
                else (
                    None,
                    [start_pos, self._pos],
                    self._pos <= start_pos + self._trivial_size,
                )
            )
        else:
            # noinspection PyStringConversionWithoutDunderMethod
            raise ValueError(f"Expecting dict or list, got {obj.__class__}.")

        if self._pos < start_pos + self._small_obj_threshold or all_small_obj:
            return (
                None,
                [start_pos, self._pos],
                self._pos <= start_pos + self._trivial_size,
            )

        return obj_toc, [start_pos, self._pos], False

    def pack(self, obj) -> dict:
        def _serialize(tree):
            t, p, _ = tree
            result = {"p": p}
            if isinstance(t, list):
                result["t"] = [_serialize(v) for v in t]
            elif isinstance(t, dict):
                result["t"] = {k: _serialize(v) for k, v in t.items()}
            return result

        return _serialize(self._pack(obj))
