"""场景定义与恢复指标采集。

指标分两类：

恢复开销（代价）
----------------
* 网络传输字节 / 帧数；
* 客户端应用条目数、CPU 时间、快照或全量转储次数；
* 代理侧保留日志字节、墓碑状态大小、快照大小、全量转储次数。

暂时错误可见时间（时间）
-------------------------
以每个网络投递点为采样边界，计算客户端在线期间其视图与代理权威视图
不一致的虚拟时长，并拆成：
* **flash（错误闪现）**：客户端持有权威视图已不存在/已变更的数据——
  只会出现在“操作已应用、对应撤回尚未到达”的窗口；
* **stale（落后）**：客户端缺少权威视图已有数据（在线追赶、尚未收敛）。
离线时段单独计时，不计入错误可见时间（用户此时看不到任何视图）。
"""

from __future__ import annotations

import json
import os
import random
import shutil
from dataclasses import dataclass, field
from typing import List, Optional

from .broker import Broker
from .protocol import Op, Undo
from .receiver import Receiver, SimulatedCrash
from .sim import Network, Sim


# ---------------------------------------------------------------------------
# 指标
# ---------------------------------------------------------------------------

@dataclass
class Metrics:
    name: str
    mode: str
    gap: int = 0
    flash_ms: float = 0.0
    stale_ms: float = 0.0
    offline_ms: float = 0.0
    convergence_ms: float = 0.0
    net_bytes: int = 0
    net_frames: int = 0
    frames_dropped_offline: int = 0
    entries_applied: int = 0
    snapshot_pushes: int = 0
    resync_pushes: int = 0
    rebuild_signals: int = 0
    client_cpu_ms: float = 0.0
    retained_log_bytes: int = 0
    retained_state_bytes: int = 0
    snapshot_bytes: int = 0
    crashes: int = 0
    converged: bool = False
    events: List[str] = field(default_factory=list)

    @staticmethod
    def header() -> List[str]:
        return [
            "scenario", "mode", "gap", "flash_ms", "stale_ms",
            "offline_ms", "convergence_ms", "net_bytes", "net_frames",
            "frames_dropped", "entries", "snapshots", "resyncs", "rebuilds",
            "client_cpu_ms", "log_bytes", "state_bytes",
            "snap_bytes", "crashes", "converged",
        ]

    def row(self) -> List:
        return [
            self.name, self.mode, self.gap,
            round(self.flash_ms, 3), round(self.stale_ms, 3),
            round(self.offline_ms, 3), round(self.convergence_ms, 3),
            self.net_bytes, self.net_frames, self.frames_dropped_offline,
            self.entries_applied,
            self.snapshot_pushes, self.resync_pushes, self.rebuild_signals,
            round(self.client_cpu_ms, 3),
            self.retained_log_bytes, self.retained_state_bytes,
            self.snapshot_bytes, self.crashes, self.converged,
        ]


# ---------------------------------------------------------------------------
# 测试台
# ---------------------------------------------------------------------------

@dataclass
class Harness:
    workdir: str
    mode: str
    name: str
    gap: int = 0
    retention_max_seqs: int = 100
    snapshot_interval: int = 50
    rng_seed: int = 7
    crash_after_persist: Optional[int] = None

    def __post_init__(self) -> None:
        os.makedirs(self.workdir, exist_ok=True)
        self.sim = Sim()
        self.net = Network(self.sim, rng=random.Random(self.rng_seed))
        self.broker = Broker(
            net=self.net, sim=self.sim, mode=self.mode,
            retention_max_seqs=self.retention_max_seqs,
            snapshot_interval=self.snapshot_interval,
        )
        self.net.connect(self.broker.addr,
                         lambda frame: self.broker.route("c1", frame))
        self.state_path = os.path.join(self.workdir, "client-state.json")
        self.agent = self.broker.register("c1", "c1")
        self.client = self._make_client()
        self.online = True
        self.hello_at: Optional[float] = 0.0
        self.events: List[str] = []
        self.crashes = 0
        self._last_sample_t = 0.0
        self._flash_ms = 0.0
        self._stale_ms = 0.0
        self._offline_ms = 0.0
        self._install_sampling()

    def _make_client(self) -> Receiver:
        return Receiver(
            client_id="c1", net=self.net, sim=self.sim,
            broker_addr=self.broker.addr, state_path=self.state_path,
            crash_after_persist=self.crash_after_persist,
            on_event=lambda name: self.events.append(f"{self.sim.now:.4f}:{name}"),
        )

    # ---- 采样：每个网络投递边界结算上一段时间窗口 ------------------------------

    def _install_sampling(self) -> None:
        original_deliver = self.net._deliver

        def deliver_and_sample(dst, data):
            t0 = self.sim.now
            original_deliver(dst, data)
            # 投递后采样：同一虚拟时刻内的整批排空是原子的，批内瞬时态
            # （如 op 与它的 undo 在同一批连续应用）不构成可见时间。
            self._accrue(t0)
            self._last_sample_t = self.sim.now

        self.net._deliver = deliver_and_sample  # type: ignore

    def _accrue(self, t0: float) -> None:
        dt = max(0.0, t0 - self._last_sample_t)
        if dt <= 0:
            return
        if not self.online:
            self._offline_ms += dt
            return
        auth = self.broker.authoritative_view()
        view = self.client.view()
        if view == auth:
            return
        # flash：客户端持有权威视图不认可的键值（含“已撤回但仍显示”）。
        if any(auth.get(k) != v for k, v in view.items()):
            self._flash_ms += dt
        # stale：权威视图已有、客户端还没追上的键值。
        if any(view.get(k) != v for k, v in auth.items()):
            self._stale_ms += dt

    # ---- 控制动作 -------------------------------------------------------------

    def submit_ops(self, n: int, prefix: str = "k") -> List[Op]:
        return [self.broker.submit_op(f"{prefix}{i % 5}", f"v{i}") for i in range(n)]

    def undo(self, op: Op) -> Optional[Undo]:
        return self.broker.submit_undo(op.op_id)

    def go_offline(self, dwell_ms: float = 0.0) -> None:
        self._accrue(self.sim.now)
        self._last_sample_t = self.sim.now
        self.net.set_offline("c1", True)
        self.online = False
        # 显式离线停留：让“离线时长”成为可测量的虚拟时间窗口。
        if dwell_ms:
            self.sim.schedule(dwell_ms, lambda: None)
            self.sim.run_until_idle()

    def go_online(self) -> None:
        self._offline_ms += self.sim.now - self._last_sample_t
        self._last_sample_t = self.sim.now
        self.net.set_offline("c1", False)
        self.online = True
        self.hello_at = self.sim.now
        self.client = self.client.restart()  # 新接收器接管 c1 地址的网络处理

    def idle_run(self) -> None:
        """跑到事件队列空闲；中途崩溃则重启并继续（崩溃只记一次）。"""
        try:
            self.sim.run_until_idle()
        except SimulatedCrash:
            self._crash_restart()
            # 重启后队列中仍可能有在途帧，继续排空；新接收器不会再崩溃。
            self.sim.run_until_idle()

    def _crash_restart(self) -> None:
        self.crashes += 1
        # 重启不额外耗时；Hello 的网络往返已含重连成本。
        self.hello_at = self.sim.now
        # 旧 Receiver 已“死亡”，新实例从 state.json 接管 c1 地址与引用。
        self.client = self.client.restart()

    # ---- 汇总 ----------------------------------------------------------------

    def converged(self) -> bool:
        return self.online and self.client.view() == self.broker.authoritative_view()

    def collect(self) -> Metrics:
        self._accrue(self.sim.now)  # 结算最后一个窗口
        m = Metrics(name=self.name, mode=self.mode, gap=self.gap)
        m.flash_ms = self._flash_ms
        m.stale_ms = self._stale_ms
        m.offline_ms = self._offline_ms
        if self.hello_at is not None and self.converged():
            # 首次收敛时刻：最后一次视图变化的时刻；全量恢复若没有
            # 逐帧变化记录，则视为应用时刻收敛。
            change_at = self.client.last_view_change_at
            anchor = change_at if change_at is not None else self.sim.now
            m.convergence_ms = max(0.0, anchor - self.hello_at)
        m.net_bytes = self.net.sent_bytes
        # net_frames 只算实际投递到端点的帧；离线丢弃单列。
        m.net_frames = self.net.delivered
        m.frames_dropped_offline = self.net.dropped
        m.entries_applied = self.client.ops_applied + self.client.undos_applied
        m.snapshot_pushes = self.agent.snapshot_pushes
        m.resync_pushes = self.agent.resync_pushes
        m.rebuild_signals = self.agent.rebuild_signals
        m.client_cpu_ms = self.client.apply_cpu_ms
        m.retained_log_bytes = self.broker.log_bytes()
        m.retained_state_bytes = self.broker.state_bytes()
        m.snapshot_bytes = self.broker.snapshot_bytes()
        m.crashes = self.crashes
        m.converged = self.converged()
        m.events = list(self.events)
        return m


def fresh_workdir(root: str, label: str) -> str:
    path = os.path.join(root, label)
    if os.path.exists(path):
        shutil.rmtree(path)
    os.makedirs(path, exist_ok=True)
    return path


def write_report(path: str, all_metrics: List[Metrics]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write("# 恢复策略对比结果\n\n")
        f.write("| " + " | ".join(Metrics.header()) + " |\n")
        f.write("|" + "---|" * len(Metrics.header()) + "\n")
        for m in all_metrics:
            f.write("| " + " | ".join(str(x) for x in m.row()) + " |\n")
        f.write("\n")
        for m in all_metrics:
            f.write(f"## {m.name} [{m.mode}]\n\n事件轨迹：\n\n")
            for e in m.events:
                f.write(f"- {e}\n")
            f.write("\n")
    # 同时写一份机器可读 JSON。
    with open(path.replace(".md", ".json"), "w", encoding="utf-8") as f:
        json.dump([dict(zip(Metrics.header(), m.row())) for m in all_metrics],
                  f, ensure_ascii=False, indent=2)
