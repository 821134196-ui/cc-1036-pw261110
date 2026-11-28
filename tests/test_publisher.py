"""发布器核心规则的单元测试。"""

import unittest
from dataclasses import FrozenInstanceError

from endpoint_publisher.publisher import (
    NOTE,
    ST_BACKFILL,
    ST_RETAINED,
    TO_RETAINED,
    Config,
    EndpointPublisher,
    VirtualClock,
)


def make(min_instances=2, ttl=10, retention=5):
    clock = VirtualClock()
    pub = EndpointPublisher(Config(min_instances, ttl, retention), clock)
    return pub, clock


def keys(pub):
    return [v.key for v in pub.view()]


def states(pub):
    return {v.key: v.state for v in pub.view()}


class TestBackfill(unittest.TestCase):
    def test_local_sufficient_means_no_remote_published(self):
        pub, _ = make()
        pub.local_probe("l1", True)
        pub.local_probe("l2", True)
        pub.remote_report("B", 1, {"b1": True})
        self.assertEqual(keys(pub), ["local/l1", "local/l2"])

    def test_backfill_only_from_confirmed_healthy(self):
        pub, clock = make()
        pub.local_probe("l1", True)  # 只有 1 个本地，缺 1 个名额
        pub.remote_report("B", 1, {"b1": True, "b2": False})  # b2 明确不健康
        pub.remote_report("D", 1, {"d1": True})
        clock.set(11)  # D 的报告已过期（到达 t=1 + TTL 10）
        pub.local_probe("l1", False)  # 本地也挂了，缺 2 个名额
        pub.expire_check()
        got = keys(pub)
        self.assertIn("B/b1", got)  # 已确认健康 → 补位
        self.assertNotIn("B/b2", got)  # 报告明确不健康 → 不可补位
        self.assertNotIn("D/d1", got)  # 报告已过期 → 不可用于新补位

    def test_backfill_withdrawn_when_local_recovers(self):
        pub, _ = make()
        pub.remote_report("B", 1, {"b1": True})
        pub.local_probe("l1", True)
        self.assertEqual(keys(pub), ["local/l1", "B/b1"])
        pub.local_probe("l2", True)  # 本地恢复充足
        self.assertEqual(keys(pub), ["local/l1", "local/l2"])


class TestStaleReportRejection(unittest.TestCase):
    def test_out_of_order_report_rejected(self):
        pub, _ = make()
        pub.remote_report("B", 8, {"b1": True})  # b2 已被移除
        pub.remote_report("B", 6, {"b1": True, "b2": True})  # 乱序旧报告
        notes = [c for c in pub.changes if c.action == NOTE]
        self.assertTrue(any("拒绝" in n.reason and "b2" in n.reason for n in notes))
        # b2 不得成为补位候选：制造名额空缺验证
        pub.local_probe("l1", True)  # 1 个本地，缺 1 个
        self.assertEqual(keys(pub), ["local/l1", "B/b1"])

    def test_equal_ts_rejected(self):
        pub, _ = make()
        pub.remote_report("B", 5, {"b1": True})
        pub.remote_report("B", 5, {"b1": False})  # 同 ts 重投，不得覆盖
        pub.local_probe("l1", True)
        self.assertEqual(keys(pub), ["local/l1", "B/b1"])


class TestExpiryAndRetention(unittest.TestCase):
    def test_expiry_then_retained_then_removed(self):
        pub, clock = make(retention=5)
        pub.remote_report("B", 1, {"b1": True})  # 到达 t=0
        pub.local_probe("l1", True)  # b1 补位
        clock.set(9)
        pub.expire_check()
        self.assertEqual(states(pub)["B/b1"], ST_BACKFILL)  # 未过期
        clock.set(10)  # 到达 t=0 + TTL 10 → 过期
        pub.expire_check()
        self.assertEqual(states(pub)["B/b1"], ST_RETAINED)
        clock.set(14)
        pub.expire_check()
        self.assertIn("B/b1", keys(pub))  # 保留窗口内仍在
        clock.set(15)  # 过期 t=10 + 保留 5s → 届满
        pub.expire_check()
        self.assertNotIn("B/b1", keys(pub))

    def test_retained_entry_not_counted_as_confirmed(self):
        pub, clock = make(retention=30)
        pub.remote_report("B", 1, {"b1": True})
        pub.local_probe("l1", True)  # [l1, b1]
        clock.set(10)
        pub.expire_check()  # b1 转保留
        pub.local_probe("l1", False)  # 本地也挂了
        # 列表里还有保留的 b1，但确认健康数为 0 → 欠额备注
        notes = [c.reason for c in pub.changes if c.action == NOTE]
        self.assertTrue(any("0/2" in n for n in notes))

    def test_reconfirm_within_retention_restores_in_place(self):
        pub, clock = make(retention=5)
        pub.remote_report("B", 1, {"b1": True})
        pub.local_probe("l1", True)
        clock.set(10)
        pub.expire_check()  # 转保留，保留至 t=15
        clock.set(12)
        pub.remote_report("B", 2, {"b1": True})  # 保留期内重新确认
        self.assertEqual(states(pub)["B/b1"], ST_BACKFILL)
        clock.set(15)  # 原保留届满时刻：不应被移除（已被新报告续上）
        pub.expire_check()
        self.assertIn("B/b1", keys(pub))

    def test_authoritative_bad_news_bypasses_retention(self):
        pub, clock = make(retention=30)
        pub.remote_report("B", 1, {"b1": True})
        pub.local_probe("l1", True)
        clock.set(3)
        pub.remote_report("B", 2, {"b1": False})  # 新鲜报告明确标记异常
        self.assertNotIn("B/b1", keys(pub))  # 立即下线，不进入保留
        self.assertFalse(any(c.action == TO_RETAINED for c in pub.changes))

    def test_old_endpoint_reappears_after_full_removal(self):
        pub, clock = make(retention=5)
        pub.remote_report("D", 1, {"d1": True})
        pub.local_probe("l1", True)  # d1 补位
        clock.set(15)
        pub.expire_check()  # 过期(10) + 保留(5) 届满，d1 被移除
        self.assertNotIn("D/d1", keys(pub))
        clock.set(20)
        pub.remote_report("D", 2, {"d1": True})  # 旧端点重新出现
        self.assertEqual(states(pub)["D/d1"], ST_BACKFILL)
        reasons = [c.reason for c in pub.changes if c.endpoint == "D/d1"]
        self.assertTrue(any("旧端点重新出现" in r for r in reasons))


class TestClientView(unittest.TestCase):
    def test_view_is_read_only_snapshot(self):
        pub, _ = make()
        pub.local_probe("l1", True)
        view = pub.view()
        self.assertIsInstance(view, tuple)
        with self.assertRaises(FrozenInstanceError):
            view[0].state = "篡改"  # type: ignore[misc]
        # 客户端拿到的快照不随后续状态变化
        pub.local_probe("l1", False)
        self.assertEqual(view[0].key, "local/l1")

    def test_clock_cannot_go_backwards(self):
        _, clock = make()
        clock.set(5)
        with self.assertRaises(ValueError):
            clock.set(4)


if __name__ == "__main__":
    unittest.main()
