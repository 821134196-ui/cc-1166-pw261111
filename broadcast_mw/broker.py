"""广播代理：只追加日志 + 每客户端投递代理（DeliveryAgent）。

两种恢复策略由 ``mode`` 选择：

* ``"tombstone"`` —— 保留撤回记录（墓碑）。日志按保留窗口截断，
  落后于窗口的客户端只能走按需全量转储（ResyncState，带附加代价）。
* ``"snapshot"`` —— 周期性下发一致快照。截断点之上的客户端走增量，
  落后于锚点的客户端原子换视图（Snapshot）。

两种模式都在内存里维护折叠后的权威状态（存活操作 + 墓碑集合）：
墓碑必须长期保留，否则晚到的撤回将无法判断“撤什么”。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .protocol import (
    Ack,
    Anchor,
    Hello,
    Op,
    RebuildRequired,
    ResyncState,
    Snapshot,
    Undo,
    frame_size,
)
from .sim import Network, Sim

# 仿真代价模型（虚拟时间毫秒 / 字节系数，场景层只做同尺度相对比较）
SNAPSHOT_BUILD_PER_KB = 0.05        # 快照落盘/构造：每 KB 0.05ms
RESYNC_DUMP_SURCHARGE_MS = 5.0     # 墓碑模式按需全量转储的额外惩罚
APPLY_COST_PER_ENTRY_MS = 0.002    # 客户端应用一条增量的处理开销
SNAPSHOT_APPLY_BASE_MS = 0.5       # 客户端原子换视图的固定开销


@dataclass
class DeliveryAgent:
    """一个客户端对应的服务端投递代理：记住进度、决定恢复路径。"""

    broker: "Broker"
    net: Network
    sim: Sim
    client_id: str
    addr: str
    acked: int = 0
    online: bool = False
    # 该代理自身的开销账
    frames_sent: int = 0
    bytes_sent: int = 0
    incremental_entries: int = 0
    snapshot_pushes: int = 0
    resync_pushes: int = 0
    rebuild_signals: int = 0
    # 恢复过程观测：hello 时刻、首次拿到正确视图时刻
    recovery_started_at: Optional[float] = None
    converged_at: Optional[float] = None

    # ---- 入帧 ----------------------------------------------------------------

    def handle(self, frame) -> None:
        if isinstance(frame, Hello):
            self._on_hello(frame)
        elif isinstance(frame, Ack):
            if frame.ack > self.acked:
                self.acked = frame.ack
            self.broker._maybe_enforce_retention()
        else:
            raise TypeError(f"broker cannot handle {frame!r}")

    def _on_hello(self, hello: Hello) -> None:
        # Hello 可能携带比代理记忆更新的进度（重启前最后一次 Ack 丢包），
        # 先采纳再判定恢复路径，避免把已同步客户端误判为需要重建。
        self.acked = max(self.acked, hello.ack)
        self.online = True
        self.recovery_started_at = self.sim.now
        self.converged_at = None
        self._start_recovery()

    def _start_recovery(self) -> None:
        """核心决策点：客户端凭什么补齐缺口。"""
        b = self.broker
        # 已完全同步的客户端（如压缩后重连的在线节点）无需任何恢复。
        if self.acked >= b.total_appended:
            self._send(Anchor(b.log_start, b.anchor_seq))
            return
        # 增量可行的判据：客户端 ack 的下一条仍在日志里。
        can_incremental = self.acked + 1 >= b.log_start

        if can_incremental:
            # 路径 1：增量重放（两种模式相同）。
            self._send(Anchor(b.log_start, b.anchor_seq))
            self._stream_incremental()
            return

        # 路径 2：缺口已被压缩——客户端必须重建视图。
        if b.mode == "snapshot":
            snap = b.latest_snapshot
            assert snap is not None, "snapshot 模式必须先有快照才能压缩"
            # 锚点不新于 ack：客户端其实已越过快照（常见于同步追加日志时
            # 快照先构建、客户端的确认尚在网络上），直接按增量补齐。
            if snap.anchor <= self.acked:
                self._send(Anchor(b.log_start, b.anchor_seq))
                self._stream_incremental()
                return
            self.rebuild_signals += 1
            self._send(RebuildRequired(snap.anchor, reason="snapshot"))
            self.snapshot_pushes += 1
            self._send(snap)
            # 快照之后的日志仍然增量补。
            self._stream_incremental(from_seq=snap.anchor + 1)
        else:
            # 墓碑模式没有快照，只能现算一份全量状态转储（贵）。
            # 全量状态锚点为 log_start-1；若它不新于 ack，说明客户端
            # 其实在窗口内，无需转储。
            resync_anchor = b.log_start - 1
            if resync_anchor <= self.acked:
                self._send(Anchor(b.log_start, b.anchor_seq))
                self._stream_incremental()
                return
            self.rebuild_signals += 1
            self._send(RebuildRequired(resync_anchor, reason="forced_resync"))
            self.resync_pushes += 1
            self.sim.schedule(RESYNC_DUMP_SURCHARGE_MS, self._dump_resync_state)

    def _dump_resync_state(self) -> None:
        b = self.broker
        b.note_resync()
        anchor = b.log_start - 1
        self._send(
            ResyncState(
                anchor=anchor,
                # 与快照同理：转储只含锚点之前的状态，之后走日志增量。
                live_ops=b.export_live_ops(before_seq=anchor + 1),
                tombstones=sorted(b.tombstones),
            )
        )
        self._stream_incremental()

    def _stream_incremental(self, from_seq: Optional[int] = None) -> None:
        b = self.broker
        start = max(self.acked + 1, b.log_start) if from_seq is None else from_seq
        for entry in b.log:
            if entry.seq >= start:
                self._send(entry)
                self.incremental_entries += 1

    def notify_new_entry(self) -> None:
        """broker 追加新日志后的钩子：在线就立即推。"""
        if not self.online:
            return
        self._stream_incremental()

    # ---- 出帧 ----------------------------------------------------------------

    def _send(self, frame) -> None:
        if not self.online:
            return
        self.frames_sent += 1
        self.bytes_sent += frame_size(frame)
        self.net.send(self.broker.addr, self.addr, frame)


@dataclass
class Broker:
    """广播代理本体：追加日志、压缩、权威状态。"""

    net: Network
    sim: Sim
    mode: str = "tombstone"  # "tombstone" | "snapshot"
    addr: str = "broker"
    retention_max_seqs: int = 100
    snapshot_interval: int = 50
    # 日志
    log: List = field(default_factory=list)
    log_start: int = 1
    # 折叠后的权威状态
    live_ops: Dict[str, list] = field(default_factory=dict)   # op_id -> [seq,key,value]
    tombstones: set = field(default_factory=set)
    # 快照（仅 snapshot 模式）
    latest_snapshot: Optional[Snapshot] = None
    snapshots_built: int = 0
    # 记账
    total_appended: int = 0
    resync_dumps: int = 0
    agents: Dict[str, DeliveryAgent] = field(default_factory=dict)
    _op_counter: int = 0

    # ---- 生命周期 -------------------------------------------------------------

    def register(self, client_id: str, addr: str) -> DeliveryAgent:
        agent = DeliveryAgent(self, self.net, self.sim, client_id, addr)
        self.agents[client_id] = agent
        return agent

    def route(self, src_addr: str, frame) -> None:
        if isinstance(frame, (Hello, Ack)):
            for agent in self.agents.values():
                if agent.addr == src_addr:
                    agent.handle(frame)
                    return
            raise KeyError(f"unknown client addr {src_addr}")
        raise TypeError(f"broker cannot accept {frame!r}")

    # ---- 写入路径 -------------------------------------------------------------

    def submit_op(self, key: str, value: str) -> Op:
        self._op_counter += 1
        op_id = f"op-{self._op_counter}"
        op = Op(seq=self._next_seq(), op_id=op_id, key=key, value=value)
        self._append(op)
        self.live_ops[op_id] = [op.seq, key, value]
        return op

    def submit_undo(self, target_op_id: str) -> Optional[Undo]:
        """撤回一个仍存活的操作；目标不存在或已撤回则返回 None。"""
        if target_op_id not in self.live_ops:
            return None
        undo = Undo(seq=self._next_seq(), target=target_op_id)
        self._append(undo)
        del self.live_ops[target_op_id]
        self.tombstones.add(target_op_id)
        return undo

    def _next_seq(self) -> int:
        # total_appended 是从未截断的逻辑长度，天然给出全局连续 seq。
        return self.total_appended + 1

    def _append(self, entry) -> None:
        self.total_appended += 1
        self.log.append(entry)
        if self.mode == "snapshot" and self.total_appended % self.snapshot_interval == 0:
            # 不在调用栈里立即压缩：此刻在线客户端的确认可能还在网络上，
            # 立即截断会把“正在追赶”的客户端误判为需要重建。延迟到事件
            # 循环空闲点（所有在途确认都已处理）再做快照与截断。
            self.sim.schedule(0.0, self.build_snapshot)
        for agent in self.agents.values():
            agent.notify_new_entry()
        self._maybe_enforce_retention()

    # ---- 压缩 / 保留 ----------------------------------------------------------

    def build_snapshot(self) -> Snapshot:
        """snapshot 模式：在当前日志头部构造一致快照并截断前缀。"""
        assert self.mode == "snapshot"
        anchor = self.total_appended
        snap = Snapshot(
            anchor=anchor,
            # 关键：快照只含锚点及之前的存活操作。构造期间可能已有新操作
            # 进入 live_ops，必须按 seq 过滤，否则与锚点后的增量区间重叠。
            live_ops=self.export_live_ops(before_seq=anchor + 1),
            tombstones=sorted(self.tombstones),
        )
        cost_ms = frame_size(snap) / 1024.0 * SNAPSHOT_BUILD_PER_KB
        self.sim.schedule(cost_ms, lambda: None)  # 计入虚拟时钟的构建开销
        self.latest_snapshot = snap
        self.snapshots_built += 1
        self._trim_log(anchor + 1)
        return snap

    def enforce_retention(self) -> None:
        """tombstone 模式：按保留窗口硬截断（慢客户端会被推去全量转储）。"""
        cutoff = self.total_appended - self.retention_max_seqs
        if cutoff >= self.log_start:
            self._trim_log(cutoff + 1)

    def _maybe_enforce_retention(self) -> None:
        if self.mode == "tombstone":
            self.enforce_retention()

    def _trim_log(self, new_start: int) -> None:
        if new_start <= self.log_start:
            return
        self.log = [e for e in self.log if e.seq >= new_start]
        self.log_start = new_start

    @property
    def anchor_seq(self) -> Optional[int]:
        return self.latest_snapshot.anchor if self.latest_snapshot else None

    # ---- 状态导出 / 视图 ------------------------------------------------------

    def export_live_ops(self, before_seq: Optional[int] = None) -> dict:
        """导出存活操作；before_seq 给定时只含 seq < before_seq 的条目。"""
        if before_seq is None:
            return {op_id: list(payload) for op_id, payload in self.live_ops.items()}
        return {
            op_id: list(payload)
            for op_id, payload in self.live_ops.items()
            if payload[0] < before_seq
        }

    def authoritative_view(self) -> Dict[str, str]:
        """按 seq 重放全部存活操作得到权威 KV 视图。"""
        view: Dict[str, list] = {}
        for payload in self.live_ops.values():
            seq, key, value = payload
            if key not in view or seq > view[key][0]:
                view[key] = [seq, value]
        return {k: v[1] for k, v in view.items()}

    # ---- 规模账 ---------------------------------------------------------------

    def log_bytes(self) -> int:
        return sum(frame_size(e) for e in self.log)

    def state_bytes(self) -> int:
        return len(
            json.dumps(
                {"live": self.export_live_ops(), "tomb": sorted(self.tombstones)},
                separators=(",", ":"),
            ).encode()
        )

    def snapshot_bytes(self) -> int:
        return frame_size(self.latest_snapshot) if self.latest_snapshot else 0

    def note_resync(self) -> None:
        self.resync_dumps += 1
