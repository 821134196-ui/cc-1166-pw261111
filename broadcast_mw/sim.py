"""离散事件仿真内核：虚拟时钟 + 可断链 / 可乱序的网络。

所有时序都用单调虚拟时钟（无真实 sleep），因此：
1. 指标可复现（固定随机种子）；
2. “暂时错误可见时间”以帧的到达/应用时刻精确切分，而不是墙钟采样。
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Callable, Dict

from .protocol import Frame, parse, encode


@dataclass
class Sim:
    """最小堆事件循环。"""

    now: float = 0.0
    _heap: list = field(default_factory=list)
    _seq: int = 0
    max_time: float = 1_000_000.0

    def schedule(self, delay: float, fn: Callable[[], None]) -> None:
        """在 now+delay 执行一次回调。"""
        self._seq += 1
        heapq.heappush(self._heap, (self.now + delay, self._seq, fn))

    def run_until_idle(self) -> None:
        while self._heap:
            t, _, fn = heapq.heappop(self._heap)
            if t > self.max_time:
                break
            self.now = t
            fn()

    def run_until(self, deadline: float) -> None:
        while self._heap and self._heap[0][0] <= deadline:
            t, _, fn = heapq.heappop(self._heap)
            self.now = t
            fn()

    def idle(self) -> bool:
        return not self._heap


@dataclass(order=True)
class _Packet:
    deliver_at: float
    order: int
    dst: str = field(compare=False)
    data: bytes = field(compare=False)


@dataclass
class Network:
    """有单向延迟、可断链、可按脚本制造乱序的消息网络。

    断链语义：对某个端点 set_offline 后，发往它的帧直接丢弃（模拟 TCP
    断连，而不是无限缓存——无限缓存等价于不断链）。恢复上线后客户端
    用 Hello(ack) 主动补拉，这正是题目要求的恢复路径。
    """

    sim: Sim
    one_way_latency: float = 0.02
    jitter: float = 0.1  # 单向延迟的 ±相对抖动幅度；0 表示确定性延迟
    rng: random.Random = field(default_factory=lambda: random.Random(7))
    _handlers: Dict[str, Callable[[Frame], None]] = field(default_factory=dict)
    _offline: set = field(default_factory=set)
    _counter: int = 0
    # 乱序脚本：[(src, dst) -> 需要“延迟到下一帧之后”的帧数]
    _reorder_credits: Dict[tuple, int] = field(default_factory=dict)
    sent_bytes: int = 0
    delivered: int = 0
    dropped: int = 0

    def connect(self, addr: str, handler: Callable[[Frame], None]) -> None:
        self._handlers[addr] = handler

    def set_offline(self, addr: str, offline: bool) -> None:
        if offline:
            self._offline.add(addr)
        else:
            self._offline.discard(addr)

    def is_offline(self, addr: str) -> bool:
        return addr in self._offline

    def force_reorder(self, src: str, dst: str, times: int = 1) -> None:
        """让 src->dst 的接下来 times 帧被推迟一帧送达（用于制造“撤回先到”）。"""
        self._reorder_credits[(src, dst)] = (
            self._reorder_credits.get((src, dst), 0) + times
        )

    def send(self, src: str, dst: str, frame: Frame) -> None:
        data = encode(frame)
        self.sent_bytes += len(data)
        if dst in self._offline:
            self.dropped += 1
            return
        # jitter=0 时退化为确定性固定延迟，便于无噪声地验证协议语义。
        jitter = self.rng.uniform(-self.jitter, self.jitter) if self.jitter else 0.0
        delay = self.one_way_latency * (1 + jitter)
        deliver_at = self.sim.now + delay
        # 乱序脚本：把这一帧额外推迟一个延迟单位，使紧随其后的帧先到。
        credits = self._reorder_credits.get((src, dst), 0)
        if credits > 0:
            self._reorder_credits[(src, dst)] = credits - 1
            deliver_at += self.one_way_latency * 2.2
        self._counter += 1
        self.sim.schedule(
            deliver_at - self.sim.now,
            lambda: self._deliver(dst, data),
        )

    def _deliver(self, dst: str, data: bytes) -> None:
        if dst in self._offline:
            self.dropped += 1
            return
        self.delivered += 1
        handler = self._handlers.get(dst)
        if handler is not None:
            handler(parse(data))
