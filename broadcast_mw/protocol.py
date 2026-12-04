"""线上帧定义与 JSON 序列化。

序号约定
========
* 每条 Op/Undo 在代理日志中占用一个全局单调递增的 ``seq``（从 1 开始）。
* 客户端的 ``ack`` 表示“已连续应用到该 seq”，代理从 ``ack+1`` 开始重传。
* 撤回帧不直接携带数据，只引用原操作的 ``op_id``——客户端据此知道
  “应撤掉什么”，即使撤回帧比原操作先到达。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Optional, Union


@dataclass(frozen=True)
class Op:
    """一次业务操作：PUT key=value，全局唯一 op_id。"""

    seq: int
    op_id: str
    key: str
    value: str


@dataclass(frozen=True)
class Undo:
    """对一次操作的撤回（墓碑），target 为原操作 op_id。"""

    seq: int
    target: str


@dataclass(frozen=True)
class Hello:
    """客户端（重）连时上报自己已持久化的进度。"""

    ack: int


@dataclass(frozen=True)
class Ack:
    """进度确认：已连续应用到 ack。"""

    ack: int


@dataclass(frozen=True)
class Anchor:
    """代理日志现状：log_start 为现存最早 seq，snapshot_anchor 为快照锚点（无快照则 None）。"""

    log_start: int
    snapshot_anchor: Optional[int]


@dataclass(frozen=True)
class RebuildRequired:
    """告知客户端：你的进度早于 log_start，增量重放已不可能，必须重建视图。"""

    anchor: int
    reason: str  # "snapshot" | "forced_resync"


@dataclass(frozen=True)
class Snapshot:
    """一致快照：anchor 处的全部存活操作与墓碑集合，原子换视图用。"""

    anchor: int
    # op_id -> [seq, key, value]
    live_ops: dict = field(default_factory=dict)
    tombstones: list = field(default_factory=list)


@dataclass(frozen=True)
class ResyncState:
    """保留撤回记录模式下、客户端落后于保留窗口时的按需全量转储。"""

    anchor: int
    live_ops: dict = field(default_factory=dict)
    tombstones: list = field(default_factory=list)


Frame = Union[Op, Undo, Hello, Ack, Anchor, RebuildRequired, Snapshot, ResyncState]

_TAGS = {
    "op": Op,
    "undo": Undo,
    "hello": Hello,
    "ack": Ack,
    "anchor": Anchor,
    "rebuild": RebuildRequired,
    "snapshot": Snapshot,
    "resync": ResyncState,
}


def encode(frame: Frame) -> bytes:
    """序列化一帧，同时用于线上字节数统计。"""
    d = dataclass_to_dict(frame)
    d["type"] = _tag_of(frame)
    return json.dumps(d, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def parse(data: bytes) -> Frame:
    d = json.loads(data.decode("utf-8"))
    tag = d.pop("type")
    cls = _TAGS[tag]
    return cls(**d)


def frame_size(frame: Frame) -> int:
    """该帧在线上占用的字节数。"""
    return len(encode(frame))


def _tag_of(frame: Frame) -> str:
    for tag, cls in _TAGS.items():
        if isinstance(frame, cls):
            return tag
    raise TypeError(f"unknown frame: {frame!r}")


def dataclass_to_dict(frame: Frame) -> dict:
    import dataclasses

    return dataclasses.asdict(frame)
