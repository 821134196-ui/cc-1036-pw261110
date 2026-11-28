"""端点发布器核心：合并本地探针与远端拓扑域的健康状态，向客户端发布只读列表。

规则
----
1. 本地健康实例始终优先发布；同域健康实例不足 ``min_instances`` 时触发远端补位。
2. 只有"已确认健康"的远端实例可以补位：所属域的最新报告未过期
   （最后到达时间 + ``report_ttl`` 之内），且报告将其标记为健康。
3. 远端报告按 ``report_ts`` 排序应用；乱序旧报告直接拒绝，防止旧状态复活。
4. 报告过期后，该域已发布的条目不立即移除，而是转为"过期保留"，
   在 ``retention_window`` 内继续留在列表；窗口届满才移除。
   保留条目不计入"确认健康"数，也不能用于新的补位。
5. 保留期内若收到该域新报告并重新确认其健康，则原位恢复为确认补位；
   若新报告明确将其标记为异常/移除，则立即下线（保留窗口不保护坏消息）。

时钟约定
--------
所有时间来自 ``VirtualClock``，只能由回放脚本显式推进（固定步长），保证可重复。
每个时钟步内：先按顺序应用到达的事件（探针/报告），再评估过期与保留到期；
因此一份恰好在新旧度边界到达的报告算"及时赶到"。
"""

from __future__ import annotations

from dataclasses import dataclass, field

# 发布条目状态
ST_LOCAL = "本地"
ST_BACKFILL = "远端补位"
ST_RETAINED = "过期保留"

# 变更动作
ADD = "加入"
REMOVE = "移除"
TO_RETAINED = "转保留"
TO_CONFIRMED = "转确认"
NOTE = "备注"


@dataclass(frozen=True)
class Config:
    min_instances: int = 2  # 同域健康实例的目标下限，不足则触发补位
    report_ttl: int = 10  # 远端报告新鲜度（秒）：超过未收到更新报告即过期
    retention_window: int = 5  # 过期条目在列表中的保留窗口（秒）


class VirtualClock:
    """固定虚拟时钟：时间只能显式前进，回放因此完全可重复。"""

    def __init__(self) -> None:
        self._now = 0

    @property
    def now(self) -> int:
        return self._now

    def set(self, t: int) -> None:
        if t < self._now:
            raise ValueError(f"虚拟时钟不可回拨: {t} < {self._now}")
        self._now = t


@dataclass
class _Domain:
    """一个远端拓扑域的最新已应用报告。"""

    last_applied_ts: int = -1
    last_arrival: int | None = None
    endpoints: dict[str, bool] = field(default_factory=dict)


@dataclass
class _Entry:
    key: str  # "local/l1" 或 "B/b1"
    state: str
    since: int
    retain_until: int | None = None


@dataclass(frozen=True)
class Change:
    """一次列表变化（或值得记录的备注），始终带原因。"""

    t: int
    endpoint: str
    action: str
    reason: str
    resulting: tuple[str, ...]  # 变化后的列表快照


@dataclass(frozen=True)
class View:
    """客户端看到的只读条目（不可变快照）。"""

    key: str
    state: str
    since: int


class EndpointPublisher:
    def __init__(self, cfg: Config, clock: VirtualClock) -> None:
        self.cfg = cfg
        self.clock = clock
        self._local: dict[str, bool] = {}
        self._domains: dict[str, _Domain] = {}
        self._published: dict[str, _Entry] = {}
        self.changes: list[Change] = []  # 只追加的变更日志
        self._removal_history: dict[str, tuple[int, str]] = {}
        self._underserved: int | None = None  # 已记录的欠额确认数，None 表示未欠额

    # ---------- 输入 ----------

    def local_probe(self, endpoint_id: str, healthy: bool) -> None:
        self._local[endpoint_id] = healthy
        self._reconcile()

    def remote_report(self, domain: str, report_ts: int, endpoints: dict[str, bool]) -> None:
        d = self._domains.setdefault(domain, _Domain())
        if report_ts <= d.last_applied_ts:
            resurrect = sorted(e for e, ok in endpoints.items() if ok and not d.endpoints.get(e))
            extra = f"；若误应用将使已下线端点复活：{', '.join(resurrect)}" if resurrect else ""
            self._log(
                f"{domain}/*",
                NOTE,
                f"拒绝乱序旧报告：ts={report_ts} ≤ 已应用 ts={d.last_applied_ts}，按时间戳丢弃{extra}",
            )
            return
        d.last_applied_ts = report_ts
        d.last_arrival = self.clock.now
        d.endpoints = dict(endpoints)
        self._reconcile()

    def expire_check(self) -> None:
        """每个时钟步调用一次：评估报告过期与保留到期。"""
        self._reconcile()

    # ---------- 客户端只读视图 ----------

    def view(self) -> tuple[View, ...]:
        return tuple(View(e.key, e.state, e.since) for e in self._ordered_entries())

    # ---------- 内部 ----------

    @staticmethod
    def _sort_key(key: str) -> tuple[int, str]:
        return (0 if key.startswith("local/") else 1, key)

    def _ordered_entries(self) -> list[_Entry]:
        return [self._published[k] for k in sorted(self._published, key=self._sort_key)]

    def _is_fresh(self, d: _Domain, now: int) -> bool:
        return d.last_arrival is not None and now < d.last_arrival + self.cfg.report_ttl

    def _confirmed_remote_keys(self) -> list[str]:
        """已确认健康的远端实例：报告未过期且被标记为健康。按 (域, id) 确定性排序。"""
        now = self.clock.now
        keys = []
        for domain in sorted(self._domains):
            d = self._domains[domain]
            if not self._is_fresh(d, now):
                continue
            for eid in sorted(d.endpoints):
                if d.endpoints[eid]:
                    keys.append(f"{domain}/{eid}")
        return keys

    def _local_healthy(self) -> int:
        return sum(1 for ok in self._local.values() if ok)

    def _reconcile(self) -> None:
        now = self.clock.now
        cfg = self.cfg

        # 期望集合：健康本地实例 + （不足时）已确认健康的远端补位
        desired: dict[str, str] = {}
        for lid in sorted(self._local):
            if self._local[lid]:
                desired[f"local/{lid}"] = ST_LOCAL
        shortage = cfg.min_instances - len(desired)
        if shortage > 0:
            for key in self._confirmed_remote_keys():
                if shortage == 0:
                    break
                desired[key] = ST_BACKFILL
                shortage -= 1

        # 现有条目：状态迁移或移除
        for key in list(self._published):
            entry = self._published[key]
            if key in desired:
                if entry.state == ST_RETAINED and desired[key] == ST_BACKFILL:
                    domain = key.split("/", 1)[0]
                    d = self._domains[domain]
                    keep = entry.retain_until
                    entry.state = ST_BACKFILL
                    entry.retain_until = None
                    self._log(
                        key,
                        TO_CONFIRMED,
                        f"保留期内被 {domain} 新报告（ts={d.last_applied_ts}）重新确认健康，"
                        f"原位恢复为确认补位（原保留至 t={keep}，未离开过列表）",
                    )
                continue
            if entry.state == ST_LOCAL:
                self._remove(key, "本地探针报告异常，移出列表")
                continue
            domain, eid = key.split("/", 1)
            d = self._domains[domain]
            if self._is_fresh(d, now):
                if d.endpoints.get(eid) is True:
                    if self._local_healthy() >= cfg.min_instances:
                        self._remove(key, "本地域健康实例恢复充足，远端补位撤回")
                    else:
                        self._remove(key, "补位名额被优先级更高的已确认实例取代")
                else:
                    self._remove(
                        key,
                        f"{domain} 最新报告（ts={d.last_applied_ts}）已将其标记为异常/移除，"
                        "立即下线（保留窗口不保护明确的坏消息）",
                    )
            else:
                expired_at = d.last_arrival + cfg.report_ttl
                if entry.state != ST_RETAINED:
                    entry.state = ST_RETAINED
                    entry.retain_until = expired_at + cfg.retention_window
                    self._log(
                        key,
                        TO_RETAINED,
                        f"{domain} 报告过期（最后到达 t={d.last_arrival}，TTL {cfg.report_ttl}s，"
                        f"t={expired_at} 起过期）；按保留窗口在列表多留至 t={entry.retain_until}",
                    )
                if now >= entry.retain_until:
                    self._remove(
                        key,
                        f"保留窗口（{cfg.retention_window}s）届满：自 t={expired_at} 过期起"
                        f"已在列表多留 {now - expired_at}s，予以移除",
                    )

        # 新增条目
        for key, st in desired.items():
            if key in self._published:
                continue
            if st == ST_LOCAL:
                reason = "本地探针报告健康，加入列表"
            else:
                domain = key.split("/", 1)[0]
                d = self._domains[domain]
                if key in self._removal_history:
                    t0, _ = self._removal_history[key]
                    reason = (
                        f"旧端点重新出现：{domain} 报告（ts={d.last_applied_ts}）重新确认其健康"
                        f"（上次于 t={t0} 被移除），补进空缺名额"
                    )
                else:
                    reason = (
                        f"同域健康实例不足（{self._local_healthy()}/{cfg.min_instances}），"
                        f"{domain} 最新报告（ts={d.last_applied_ts}）已确认其健康，补位"
                    )
            self._published[key] = _Entry(key, st, now)
            self._log(key, ADD, reason)

        # 欠额备注（确认数变化时才记录，避免逐拍刷屏）
        confirmed = sum(1 for e in self._published.values() if e.state != ST_RETAINED)
        if confirmed < cfg.min_instances:
            if self._underserved != confirmed:
                self._underserved = confirmed
                standby = [k for k in self._confirmed_remote_keys() if k not in self._published]
                detail = "，且无更多已确认远端候选" if not standby else f"，候选 {standby} 待补"
                self._log("-", NOTE, f"确认健康条目仅 {confirmed}/{cfg.min_instances}{detail}；过期保留条目不计入确认数")
        elif self._underserved is not None:
            self._underserved = None
            self._log("-", NOTE, f"确认健康条目恢复至 {confirmed}/{cfg.min_instances}")

    def _remove(self, key: str, reason: str) -> None:
        del self._published[key]
        self._removal_history[key] = (self.clock.now, reason)
        self._log(key, REMOVE, reason)

    def _log(self, key: str, action: str, reason: str) -> None:
        snapshot = tuple(f"{e.key}({e.state})" for e in self._ordered_entries())
        self.changes.append(Change(self.clock.now, key, action, reason, snapshot))
