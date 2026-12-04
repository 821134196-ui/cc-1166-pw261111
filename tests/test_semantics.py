"""关键语义单元测试：撤回先到、压缩重建、崩溃幂等、快照原子性。"""

import os
import tempfile
import unittest

from broadcast_mw.broker import Broker
from broadcast_mw.protocol import Op, RebuildRequired, ResyncState, Snapshot, Undo
from broadcast_mw.receiver import Receiver, SimulatedCrash
from broadcast_mw.scenarios import Harness, fresh_workdir
from broadcast_mw.sim import Network, Sim

WORK = os.path.join(tempfile.gettempdir(), "broadcast-mw-tests")


def make(mode: str, **kw):
    label = kw.pop("label", f"case-{mode}-{os.getpid()}")
    return Harness(fresh_workdir(WORK, label), mode=mode, name=label, **kw)


class TestUndoBeforeOp(unittest.TestCase):
    def test_pending_undo_blocks_visibility(self):
        h = make("tombstone")
        h.submit_ops(3)
        target = h.broker.submit_op("k", "should-never-show")
        h.net.force_reorder("broker", "c1", 1)
        h.undo(target)
        h.idle_run()
        self.assertNotIn("k", h.client.view())
        self.assertIn(target.op_id, h.client.tombstones)
        self.assertEqual(h.client.pending_undo, set())
        self.assertTrue(h.converged())

    def test_undo_of_live_op_removes_it(self):
        h = make("tombstone")
        ops = h.submit_ops(4)
        h.idle_run()
        h.undo(ops[2])
        h.idle_run()
        self.assertTrue(h.converged())
        self.assertIn(ops[2].op_id, h.client.tombstones)
        self.assertNotIn(ops[2].op_id, h.client.live_ops)


class TestCompactionRebuild(unittest.TestCase):
    def test_tombstone_mode_forced_resync(self):
        h = make("tombstone", retention_max_seqs=10, label="tomb-compact", gap=50)
        h.submit_ops(5)
        h.idle_run()
        h.go_offline()
        h.submit_ops(50)
        h.idle_run()
        h.go_online()
        h.idle_run()
        self.assertGreaterEqual(h.agent.rebuild_signals, 1)
        self.assertEqual(h.agent.resync_pushes, 1)
        self.assertEqual(h.client.resyncs_applied, 1)
        self.assertTrue(h.converged())

    def test_snapshot_mode_anchor_rebuild(self):
        h = make("snapshot", snapshot_interval=5, retention_max_seqs=10,
                 label="snap-compact", gap=50)
        h.submit_ops(5)
        h.idle_run()
        self.assertIsNotNone(h.broker.latest_snapshot)
        h.go_offline()
        h.submit_ops(50)
        h.idle_run()
        h.go_online()
        h.idle_run()
        self.assertGreaterEqual(h.agent.rebuild_signals, 1)
        self.assertGreaterEqual(h.agent.snapshot_pushes, 1)
        self.assertGreaterEqual(h.client.snapshots_applied, 1)
        self.assertTrue(h.converged())

    def test_incremental_when_within_window(self):
        # 保留窗口 50：离线只产生 5 条增量，客户端仍在窗口内，走纯增量。
        h = make("snapshot", snapshot_interval=50, retention_max_seqs=50,
                 label="snap-incremental")
        h.submit_ops(25)
        h.idle_run()
        h.go_offline()
        h.submit_ops(5)
        h.idle_run()
        h.go_online()
        h.idle_run()
        self.assertEqual(h.agent.rebuild_signals, 0)
        self.assertEqual(h.agent.snapshot_pushes, 0)
        self.assertTrue(h.converged())


class TestCrashAndIdempotency(unittest.TestCase):
    def test_crash_after_persist_before_ack(self):
        from broadcast_mw.receiver import SimulatedCrash
        h = make("tombstone", crash_after_persist=2, label="crash-1")
        # 只投递两条：第 2 条落盘后立即崩溃，Ack 未发出。
        h.broker.submit_op("a", "1")
        h.broker.submit_op("b", "2")
        try:
            h.sim.run_until_idle()
        except SimulatedCrash:
            h._crash_restart()
        self.assertEqual(h.crashes, 1)
        self.assertEqual(h.client.hwm, 2)
        # 新实例从 state.json 重启，落盘进度仍然有效。
        h.sim.run_until_idle()
        self.assertTrue(h.converged())
        self.assertEqual(h.client.hwm, h.broker.total_appended)

    def test_no_double_apply_after_crash(self):
        h = make("snapshot", crash_after_persist=4, label="crash-2")
        h.submit_ops(8)
        h.idle_run()
        self.assertEqual(h.crashes, 1)
        h.client = h.client.restart()
        h.idle_run()
        self.assertTrue(h.converged())
        # 应用次数不能超过日志条目数（无重复应用）。
        self.assertLessEqual(h.client.ops_applied, h.broker.total_appended)

    def test_duplicate_frame_is_idempotent(self):
        """直接重放已确认帧：接收器必须幂等丢弃而不是二次应用。"""
        h = make("tombstone", label="dup-frame")
        ops = h.submit_ops(3)
        h.idle_run()
        hwm_before = h.client.hwm
        applied_before = h.client.ops_applied
        # 模拟代理重传：把前两帧再投递一遍。
        h.client.handle(ops[0])
        h.client.handle(ops[1])
        self.assertEqual(h.client.hwm, hwm_before)
        self.assertEqual(h.client.ops_applied, applied_before)
        self.assertTrue(any("dup_dropped" in e for e in h.events))

    def test_redelivery_overlap_after_ack_crash(self):
        """已确认一批、崩溃在下一批的确认窗口：重传区间与落盘进度重叠。"""
        h = make("tombstone", crash_after_persist=8, label="crash-3")
        h.submit_ops(5)
        h.idle_run()  # 前 5 条完整确认
        self.assertEqual(h.agent.acked, 5)
        h.submit_ops(5)
        h.idle_run()  # 第 8 条落盘后崩溃，ack 只到 7
        self.assertEqual(h.crashes, 1)
        h.client = h.client.restart()
        h.idle_run()
        self.assertTrue(h.converged())
        self.assertTrue(any("dup_dropped" in e for e in h.events))


class TestSnapshotSemantics(unittest.TestCase):
    def test_snapshot_carries_tombstones(self):
        b = Broker.__new__(Broker)
        # 直接验证快照导出包含墓碑，晚到的撤回不会“复活”数据。
        h = make("snapshot", snapshot_interval=4, label="snap-tomb")
        ops = h.submit_ops(4)
        h.idle_run()
        h.undo(ops[0])
        h.submit_ops(3)
        h.idle_run()
        snap = h.broker.latest_snapshot
        self.assertIn(ops[0].op_id, snap.tombstones)

    def test_rebuild_required_anchor_matches(self):
        h = make("snapshot", snapshot_interval=5, label="anchor")
        h.submit_ops(20)
        h.idle_run()
        h.go_offline()
        h.submit_ops(10)
        h.idle_run()
        h.go_online()
        h.idle_run()
        self.assertTrue(h.converged())
        self.assertIsNone(h.client.rebuild)  # 已被全量状态消费


class TestPersistenceAtomicity(unittest.TestCase):
    def test_state_file_rewritten_atomically(self):
        h = make("tombstone", label="atomic")
        h.submit_ops(3)
        h.idle_run()
        self.assertTrue(os.path.exists(h.state_path))
        self.assertFalse(os.path.exists(h.state_path + ".tmp"))
        self.assertEqual(h.client.hwm, 3)
        self.assertEqual(h.client.view(), h.broker.authoritative_view())


if __name__ == "__main__":
    unittest.main(verbosity=2)
