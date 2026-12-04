"""接收器（客户端）。

关键不变量
==========
1. **先落盘、后确认**：业务状态原子写入 state.json 成功后才回 Ack；
   写入与确认之间可以注入崩溃（crash_before_ack），重启后用已落盘的
   ack 补 Hello，由代理重传——重复帧按 seq 幂等丢弃，不会重复应用。
2. **撤回先到也成立**：Undo 引用 op_id 而不是位置。撤回先到且原操作
   尚未应用时，op_id 进入 ``pending_undo``；原操作到达即被立刻墓碑化，
   业务视图从不出现这条本应被撤掉的数据。
3. **何时必须重建视图**：收到 RebuildRequired 即判定增量重放不可能
   （自己的 ack 早于代理现存 log_start），随后用 Snapshot/ResyncState
   原子替换整个视图，而不是在残缺日志上继续叠加。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

from .protocol import (
    Ack,
    Anchor,
    Hello,
    Op,
    RebuildRequired,
    ResyncState,
    Snapshot,
    Undo,
)
from .sim import Network, Sim


class SimulatedCrash(Exception):
    """在“状态已落盘、确认未发出”的窗口内被注入的进程退出。"""


@dataclass
class Receiver:
    client_id: str
    net: Network
    sim: Sim
    broker_addr: str
    state_path: str
    # 崩溃注入：在第几次“落盘后”崩溃（None 表示不崩溃）
    crash_after_persist: Optional[int] = None
    # 观测回调
    on_event: Optional[Callable[[str], None]] = None
    # ---- 持久化状态（state.json 中的字段） ----
    hwm: int = 0
    live_ops: Dict[str, list] = field(default_factory=dict)  # op_id -> [seq,key,value]
    tombstones: set = field(default_factory=set)
    pending_undo: set = field(default_factory=set)
    # ---- 仅内存状态 ----
    reassembly: Dict[int, object] = field(default_factory=dict)
    rebuild: Optional[RebuildRequired] = None
    # 全量帧若因网络抖动早于 RebuildRequired 到达，先挂起等通知。
    pending_full_state: Optional[object] = None
    _persist_count: int = 0
    # 客户端侧记账
    frames_received: int = 0
    ops_applied: int = 0
    undos_applied: int = 0
    snapshots_applied: int = 0
    resyncs_applied: int = 0
    view_changes: int = 0
    last_view_change_at: Optional[float] = None
    apply_cpu_ms: float = 0.0

    # ---- 生命周期 -------------------------------------------------------------

    def __post_init__(self) -> None:
        self.net.connect(self.client_id, self.handle)
        if os.path.exists(self.state_path):
            self._load()
        # （重）连：用已持久化的进度补拉。
        self.net.send(self.client_id, self.broker_addr, Hello(ack=self.hwm))

    def restart(self) -> "Receiver":
        """模拟进程重启：内存清空，从 state.json 恢复，再发 Hello。

        崩溃注入是一次性事件：重启后清除，避免在重放窗口里二次崩溃。
        """
        return Receiver(
            client_id=self.client_id,
            net=self.net,
            sim=self.sim,
            broker_addr=self.broker_addr,
            state_path=self.state_path,
            crash_after_persist=None,
            on_event=self.on_event,
        )

    # ---- 入帧 ----------------------------------------------------------------

    def handle(self, frame) -> None:
        self.frames_received += 1
        if isinstance(frame, (Op, Undo)):
            self._handle_data(frame)
        elif isinstance(frame, RebuildRequired):
            self.rebuild = frame
            self._emit("rebuild_required")
            if self.pending_full_state is not None:
                state, self.pending_full_state = self.pending_full_state, None
                self._apply_full_state(state)
        elif isinstance(frame, (Snapshot, ResyncState)):
            if self.rebuild is None:
                self.pending_full_state = frame
            else:
                self._apply_full_state(frame)
        elif isinstance(frame, Anchor):
            # 代理日志现状通告：仅信息用途，重建判定以 RebuildRequired 为准。
            self._emit("anchor_seen")
        else:
            raise TypeError(f"receiver cannot handle {frame!r}")

    def _handle_data(self, frame) -> None:
        # 幂等：已应用过的 seq 直接丢弃（重传 / 重启补拉都走这里）。
        if frame.seq <= self.hwm:
            self._emit("dup_dropped")
            return
        # 快照/全量转储已经覆盖到更后面的旧帧，同样丢弃。
        if self.rebuild is not None and frame.seq <= self.rebuild.anchor:
            self._emit("stale_dropped")
            return
        self.reassembly[frame.seq] = frame
        self._drain()

    def _drain(self) -> None:
        """严格按 seq 连续应用重组缓冲区，遇任意空洞立即停下。

        关键不变量：只能应用 ``seq == hwm+1`` 的帧。缓冲区里存在更靠后的
        帧不构成跳过空洞的理由——典型反例是乱序投递：op-11 已缓存、
        undo-12 未到，若此时 seq 1 到达就一路排空到 11，会把本应被
        撤回的 op-11 先渲染进视图。停在空洞前等缺失帧补齐即可。
        """
        from .broker import APPLY_COST_PER_ENTRY_MS

        nxt = self.hwm + 1
        while nxt in self.reassembly:
            frame = self.reassembly[nxt]
            self.reassembly.pop(nxt)
            changed = self._apply(frame)
            self.apply_cpu_ms += APPLY_COST_PER_ENTRY_MS
            self.hwm = nxt
            self.persist()
            if changed:
                self.view_changes += 1
                self.last_view_change_at = self.sim.now
                self._emit("view_change")
            self._ack()
            nxt += 1

    def _apply(self, frame) -> bool:
        """返回业务视图是否发生变化。"""
        if isinstance(frame, Op):
            self.ops_applied += 1
            if frame.op_id in self.pending_undo:
                # 撤回先到：原操作一落地就墓碑化，视图永不显示它。
                self.pending_undo.discard(frame.op_id)
                self.tombstones.add(frame.op_id)
                return False
            if frame.op_id in self.tombstones:
                return False
            self.live_ops[frame.op_id] = [frame.seq, frame.key, frame.value]
            return True
        if isinstance(frame, Undo):
            self.undos_applied += 1
            if frame.target in self.live_ops:
                del self.live_ops[frame.target]
                self.tombstones.add(frame.target)
                return True
            # 原操作还没到：挂起，等 Op 到达时兑现。
            self.pending_undo.add(frame.target)
            return False
        raise TypeError(frame)

    # ---- 全量恢复（重建视图） -------------------------------------------------

    def _apply_full_state(self, state) -> None:
        assert self.rebuild is not None, "必须先收到 RebuildRequired"
        assert state.anchor == self.rebuild.anchor, "全量状态与锚点不一致"
        from .broker import SNAPSHOT_APPLY_BASE_MS

        # 原子换视图：丢弃所有锚点之前的内存帧与旧视图。
        self.reassembly = {s: f for s, f in self.reassembly.items() if s > state.anchor}
        self.live_ops = {op_id: list(payload) for op_id, payload in state.live_ops.items()}
        self.tombstones = set(state.tombstones)
        self.pending_undo = {t for t in self.pending_undo if t not in self.tombstones}
        self.hwm = state.anchor
        self.apply_cpu_ms += SNAPSHOT_APPLY_BASE_MS
        if isinstance(state, Snapshot):
            self.snapshots_applied += 1
            kind = "snapshot"
        else:
            self.resyncs_applied += 1
            kind = "resync"
        self.rebuild = None
        self.persist()
        self.view_changes += 1
        self.last_view_change_at = self.sim.now
        self._emit(f"{kind}_applied")
        self._ack()
        self._drain()  # 锚点之后若已有缓存帧，继续按序应用

    # ---- 视图 ----------------------------------------------------------------

    def view(self) -> Dict[str, str]:
        """由存活操作按 seq 折叠出当前 KV 视图。"""
        folded: Dict[str, list] = {}
        for payload in self.live_ops.values():
            seq, key, value = payload
            if key not in folded or seq > folded[key][0]:
                folded[key] = [seq, value]
        return {k: v[1] for k, v in folded.items()}

    # ---- 持久化与确认 ---------------------------------------------------------

    def persist(self) -> None:
        """原子写 state.json（tmp + rename），崩溃只会留下旧版本。"""
        doc = {
            "hwm": self.hwm,
            "live_ops": self.live_ops,
            "tombstones": sorted(self.tombstones),
            "pending_undo": sorted(self.pending_undo),
        }
        tmp = f"{self.state_path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_path)
        self._persist_count += 1
        self._emit("persist")
        if self.crash_after_persist == self._persist_count:
            # 落盘成功、Ack 未发——模拟题目要求的退出窗口。
            self._emit("crash")
            raise SimulatedCrash(self.client_id)

    def _ack(self) -> None:
        self.net.send(self.client_id, self.broker_addr, Ack(ack=self.hwm))

    def _load(self) -> None:
        with open(self.state_path, "r", encoding="utf-8") as f:
            doc = json.load(f)
        self.hwm = doc["hwm"]
        self.live_ops = {op_id: list(payload) for op_id, payload in doc["live_ops"].items()}
        self.tombstones = set(doc["tombstones"])
        self.pending_undo = set(doc.get("pending_undo", []))

    def _emit(self, name: str) -> None:
        if self.on_event is not None:
            self.on_event(name)

    # ---- 记账 ----------------------------------------------------------------

    def state_file_bytes(self) -> int:
        return os.path.getsize(self.state_path) if os.path.exists(self.state_path) else 0
