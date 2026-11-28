"""回放脚本的自检验证：锁定两种保留窗口下的关键预期行为。"""

import unittest

from endpoint_publisher.publisher import ADD, NOTE, REMOVE, ST_RETAINED, TO_CONFIRMED
from endpoint_publisher.replay import LONG, SHORT, run_scenario


class TestReplay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.short = run_scenario(SHORT)
        cls.long = run_scenario(LONG)

    def test_stale_report_rejected_in_both_runs(self):
        for res in (self.short, self.long):
            rejections = [c for c in res.pub.changes if "拒绝" in c.reason]
            self.assertEqual(len(rejections), 1)
            self.assertEqual(rejections[0].t, 9)
            self.assertIn("b2", rejections[0].reason)  # 指出会复活的端点
        # b2 从未进入任何一次的列表
        for res in (self.short, self.long):
            for vs in res.snapshots.values():
                self.assertNotIn("B/b2", [v.key for v in vs])

    def test_collective_restart_triggers_same_tick_backfill(self):
        for res in (self.short, self.long):
            adds = {}
            for c in res.pub.changes:
                if c.action == ADD:
                    adds.setdefault(c.endpoint, c.t)  # 首次补位时间
            self.assertEqual(adds.get("B/b1"), 10)  # 本地 t=10 宕机，同拍补位
            self.assertEqual(adds.get("D/d1"), 10)

    def test_short_retention_removes_d1_at_16(self):
        removes = [c for c in self.short.pub.changes if c.action == REMOVE and c.endpoint == "D/d1"]
        self.assertEqual(removes[0].t, 16)  # 过期 t=11 + 保留 5s
        # 移除后 d1 缺席，直到 t=20 重新出现
        for t in range(16, 20):
            self.assertNotIn("D/d1", [v.key for v in self.short.snapshots[t]])
        readds = [c for c in self.short.pub.changes if c.action == ADD and c.endpoint == "D/d1"]
        self.assertEqual(readds[-1].t, 20)
        self.assertIn("旧端点重新出现", readds[-1].reason)

    def test_long_retention_bridges_report_outage(self):
        # d1 从 t=10 补位到 t=26 撤回，全程连续在列表
        for t in range(10, 26):
            self.assertIn("D/d1", [v.key for v in self.long.snapshots[t]])
        # t=20 是原位转确认，而不是移除后重加
        trans = [c for c in self.long.pub.changes if c.action == TO_CONFIRMED and c.endpoint == "D/d1"]
        self.assertEqual(len(trans), 1)
        self.assertEqual(trans[0].t, 20)
        d1_removes = [
            c for c in self.long.pub.changes if c.action == REMOVE and c.endpoint == "D/d1" and c.t < 26
        ]
        self.assertEqual(d1_removes, [])

    def test_retention_metrics(self):
        ms, ml = self.short.metrics, self.long.metrics
        # 过期滞留：5s vs 9s（t=11 起，分别到 t=16 移除 / t=20 重新确认）
        self.assertEqual(ms["retained_ticks"], 5)
        self.assertEqual(ml["retained_ticks"], 9)
        # 列表低于目标规模的时长：短保留有 4s 空窗，长保留没有
        self.assertEqual(ms["below_total"], 4)
        self.assertEqual(ml["below_total"], 0)
        # 确认健康不足时长两者相同：保留条目不算确认数
        self.assertEqual(ms["below_confirmed"], 9)
        self.assertEqual(ml["below_confirmed"], 9)
        # d1 会员空窗
        self.assertEqual(ms["gaps"]["D/d1"], 4)
        self.assertEqual(ml["gaps"]["D/d1"], 0)

    def test_backfill_withdrawn_on_recovery(self):
        for res in (self.short, self.long):
            final = res.snapshots[max(res.snapshots)]
            self.assertEqual([v.key for v in final], ["local/l1", "local/l2"])

    def test_retained_never_used_as_backfill_source(self):
        # 过期保留状态的条目只能是"曾在列表里"的，不能是过期后新加入的
        for res in (self.short, self.long):
            for c in res.pub.changes:
                if c.action == ADD:
                    self.assertNotIn("(过期保留)", c.resulting[-1] if c.resulting else "")
            for t, vs in res.snapshots.items():
                retained = [v for v in vs if v.state == ST_RETAINED]
                for v in retained:
                    self.assertLess(v.since, t)  # 保留条目必为早前加入，非过期后新增


if __name__ == "__main__":
    unittest.main()
