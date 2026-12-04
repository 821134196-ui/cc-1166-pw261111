"""场景运行入口：四种故障形态 × 两种恢复策略，外加缺口规模扫描。

运行：python3 -m run_scenarios
输出：results/report.md、results/report.json，并在终端打印对比表。
"""

from __future__ import annotations

import os
import tempfile
from typing import List

from broadcast_mw.protocol import Op
from broadcast_mw.scenarios import Harness, Metrics, fresh_workdir, write_report

ROOT = os.path.dirname(os.path.abspath(__file__))
RESULT_DIR = os.path.join(ROOT, "results")
WORK_ROOT = os.path.join(tempfile.gettempdir(), "broadcast-mw-runs")


# ---------------------------------------------------------------------------
# S1 撤回先到（网络乱序），客户端始终在线
# ---------------------------------------------------------------------------

def s1_reorder(mode: str, label: str) -> Metrics:
    h = Harness(fresh_workdir(WORK_ROOT, label), mode=mode, name="S1-reorder")
    h.net.jitter = 0.0  # 确定性延迟：flash 只反映 pending-undo 机制本身
    h.submit_ops(10)
    # 制造一次乱序：让 op-11 的投递晚于它的撤回（撤回先到）。
    target = h.broker.submit_op("hot", "visible-then-undone")
    h.net.force_reorder("broker", "c1", times=1)
    undo = h.undo(target)
    assert undo is not None
    h.submit_ops(5)
    h.idle_run()
    m = h.collect()
    # 语义断言：被撤回的键值绝不出现在最终视图，且全程无错误闪现。
    assert "hot" not in h.client.view(), "pending undo 未兑现，撤回数据泄漏"
    assert h.client.view() == h.broker.authoritative_view()
    assert m.flash_ms == 0.0, f"撤回先到不应产生 flash，实测 {m.flash_ms}"
    return m


# ---------------------------------------------------------------------------
# S2 离线回归：离线期间累积 gap 条变更（含撤回），上线补齐
# ---------------------------------------------------------------------------

def s2_offline_gap(mode: str, gap: int, label: str) -> Metrics:
    # 保留窗口取缺口最大值，确保 gap=20/100 走纯增量、gap=400 才触发重建，
    # 从而在同一组场景里同时观察到两条恢复路径。
    h = Harness(fresh_workdir(WORK_ROOT, label), mode=mode,
                name=f"S2-offline-gap-{gap}", gap=gap,
                retention_max_seqs=500, snapshot_interval=500)
    h.submit_ops(5)
    h.idle_run()
    h.go_offline(dwell_ms=10.0)
    # 离线期间：一半普通操作 + 对其中一条的撤回 + 其余操作。
    offline_ops = h.submit_ops(gap)
    if offline_ops:
        h.undo(offline_ops[0])
    h.idle_run()  # 离线帧全部丢弃
    h.go_online()
    h.idle_run()
    m = h.collect()
    assert h.converged(), "离线回归后未收敛"
    return m


# ---------------------------------------------------------------------------
# S3 历史压缩后回归：缺口超过保留窗口/快照锚点，必须重建视图
# ---------------------------------------------------------------------------

def s3_compaction(mode: str, label: str) -> Metrics:
    # 很小的保留窗口 / 快照间隔，确保压缩必然发生。
    h = Harness(fresh_workdir(WORK_ROOT, label), mode=mode,
                name="S3-compaction-rebuild", gap=120,
                retention_max_seqs=20, snapshot_interval=20)
    h.submit_ops(10)
    h.idle_run()
    h.go_offline(dwell_ms=10.0)
    h.submit_ops(120)
    h.idle_run()
    h.go_online()
    h.idle_run()
    m = h.collect()
    assert h.agent.rebuild_signals >= 1, "压缩后未触发 RebuildRequired"
    assert h.converged(), "重建后未收敛"
    return m


# ---------------------------------------------------------------------------
# S4 保存业务状态后、确认进度前退出（崩溃恢复 + 重传幂等）
# ---------------------------------------------------------------------------

def s4_crash_between_persist_and_ack(mode: str, label: str) -> Metrics:
    """保存业务状态后、确认进度前退出。

    时序：先同步并确认前 10 条 -> 再来 10 条，在第 3 次落盘后崩溃
    （该批的确认尚未全部发出）-> 离线再积累 20 条 -> 重启回归，
    Hello 只带落盘进度，代理重传区间与已落盘部分重叠 -> 幂等丢弃。
    """
    h = Harness(fresh_workdir(WORK_ROOT, label), mode=mode,
                name="S4-crash-persist-before-ack", gap=20,
                crash_after_persist=13)  # 10（首批）+3
    h.submit_ops(10)
    h.idle_run()  # 首批完整确认
    assert h.agent.acked == 10
    h.submit_ops(10)
    h.idle_run()  # 第 13 次落盘后崩溃
    assert h.crashes == 1, "崩溃注入未生效"
    h.go_offline(dwell_ms=10.0)
    h.submit_ops(20)
    h.idle_run()
    h.go_online()    # 重启恢复：Hello 带落盘 ack，代理重传重叠区间
    h.idle_run()
    m = h.collect()
    assert h.converged(), "崩溃恢复后未收敛"
    assert any("dup_dropped" in e for e in h.events), "未观察到重传幂等丢弃"
    return m


def s5_online_undo_delay(mode: str, label: str) -> Metrics:
    """在线、无乱序脚本：操作先可见，撤回在若干业务操作之后才到达。

    与 S1 对照：这里撤回没有先到，数据在 op 应用到 undo 应用之间
    合法地处于“已发布、待撤回”状态，flash 窗口即正常网络+处理延迟；
    pending_undo 机制只在撤回先到时消灭闪现，不能撤销已发布的事实。
    """
    h = Harness(fresh_workdir(WORK_ROOT, label), mode=mode,
                name="S5-online-undo-delay")
    target = h.broker.submit_op("hot", "published")
    h.idle_run()  # 操作先到达并可见
    h.submit_ops(8)
    h.undo(target)  # 撤回在 8 条业务操作之后才提交
    h.idle_run()
    m = h.collect()
    assert h.converged()
    assert "hot" not in h.client.view()
    return m


def main() -> List[Metrics]:
    os.makedirs(RESULT_DIR, exist_ok=True)
    all_metrics: List[Metrics] = []

    all_metrics.append(s1_reorder("tombstone", "s1-tomb"))
    all_metrics.append(s1_reorder("snapshot", "s1-snap"))

    for gap in (20, 100, 400):
        all_metrics.append(s2_offline_gap("tombstone", gap, f"s2-tomb-{gap}"))
        all_metrics.append(s2_offline_gap("snapshot", gap, f"s2-snap-{gap}"))

    all_metrics.append(s3_compaction("tombstone", "s3-tomb"))
    all_metrics.append(s3_compaction("snapshot", "s3-snap"))

    all_metrics.append(s4_crash_between_persist_and_ack("tombstone", "s4-tomb"))
    all_metrics.append(s4_crash_between_persist_and_ack("snapshot", "s4-snap"))

    all_metrics.append(s5_online_undo_delay("tombstone", "s5-tomb"))
    all_metrics.append(s5_online_undo_delay("snapshot", "s5-snap"))

    write_report(os.path.join(RESULT_DIR, "report.md"), all_metrics)

    widths = [18, 10] + [12] * (len(Metrics.header()) - 2)
    print(" | ".join(str(h).ljust(w) for h, w in zip(Metrics.header(), widths)))
    for m in all_metrics:
        print(" | ".join(str(x).ljust(w) for x, w in zip(m.row(), widths)))
    return all_metrics


if __name__ == "__main__":
    main()
