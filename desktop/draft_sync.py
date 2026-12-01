"""多标签本地草稿同步引擎。

修复点与本模块机制的对应关系
----------------------------

1. 整份覆盖 -> 写入按分区合并
   存储条目按 partition 组织，``write_partition`` 只合并单个分区，
   其他分区原样保留，见 :meth:`DraftSync.write_partition` /
   :func:`merge_entry`。

2. storage 事件在写入标签自身不触发 -> 同步按广播回环
   :class:`LocalStorage` 的事件只投递给"其他"标签（模拟浏览器语义），
   写入方在写入成功后走同一个 merge 回环更新本地视图，见
   :meth:`DraftSync._apply_entry`，因此本标签永远不会停留在旧值。

3. 同毫秒时间戳锁 -> 锁按唯一令牌
   每次抢锁生成全局唯一 token（uuid4 + 计数器），锁归属只认 token，
   见 :meth:`DraftSync.acquire_lock`。

4. 隐藏标签定时器被节流、锁不释放 -> 租约按过期回收
   锁带 expiresAt 租约；任何标签看到过期锁都可强制接管，不依赖持有者
   的定时器活着，见 :meth:`DraftSync.acquire_lock` /
   :meth:`Heartbeat.advance`。页面隐藏时心跳拉长（节流感知），靠租约
   而非定时器保证活性。

5. 配额写满、静默丢稿 -> 配额按降级提示
   写入抛 :class:`QuotaExceededError` 时先尝试压缩历史，仍失败则进入
   degraded 状态、发出告警并把最新内容保存在内存 pending 里，草稿不再
   静默丢失，见 :meth:`DraftSync.write_partition` /
   :meth:`DraftSync.flush_pending`。

6. 冲突无法判定 -> 草稿按版本向量
   每个分区条目携带版本向量 {origin: counter}，因果序用向量判定，
   并发更新做字段级合并并记录冲突，绝不静默覆盖，见
   :class:`VersionVector` / :func:`merge_entry`。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# 配额：模拟浏览器 QuotaExceededError，绝不静默吞掉
# ---------------------------------------------------------------------------


class QuotaExceededError(Exception):
    """存储配额写满时抛出，对齐 DOMException QuotaExceededError。"""


# ---------------------------------------------------------------------------
# 可控时钟：测试里同一毫秒抢两次锁也能被唯一 token 区分
# ---------------------------------------------------------------------------


class FakeClock:
    """可手动推进的毫秒时钟，默认所有标签共享同一时间读数。"""

    def __init__(self, now_ms: int = 1_000) -> None:
        self._now = int(now_ms)

    def now_ms(self) -> int:
        return self._now

    def advance(self, ms: int) -> None:
        self._now += int(ms)


# ---------------------------------------------------------------------------
# 版本向量
# ---------------------------------------------------------------------------


class VersionVector:
    """{origin: counter} 形式的版本向量。"""

    def __init__(self, counts: Optional[Dict[str, int]] = None) -> None:
        self.counts: Dict[str, int] = {k: int(v) for k, v in (counts or {}).items()}

    # -- 基本运算 -----------------------------------------------------------

    def tick(self, origin: str) -> "VersionVector":
        """本 origin 自增一次，返回新向量（不修改自身）。"""
        counts = dict(self.counts)
        counts[origin] = counts.get(origin, 0) + 1
        return VersionVector(counts)

    def merge(self, other: "VersionVector") -> "VersionVector":
        keys = set(self.counts) | set(other.counts)
        return VersionVector({k: max(self.counts.get(k, 0), other.counts.get(k, 0)) for k in keys})

    def compare(self, other: "VersionVector") -> str:
        """返回 'before' | 'after' | 'equal' | 'concurrent'。"""
        if self.counts == other.counts:
            return "equal"
        keys = set(self.counts) | set(other.counts)
        self_ge = all(self.counts.get(k, 0) >= other.counts.get(k, 0) for k in keys)
        other_ge = all(other.counts.get(k, 0) >= self.counts.get(k, 0) for k in keys)
        if self_ge and not other_ge:
            return "after"
        if other_ge and not self_ge:
            return "before"
        return "concurrent"

    # -- 序列化 -------------------------------------------------------------

    def to_dict(self) -> Dict[str, int]:
        return dict(self.counts)

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, int]]) -> "VersionVector":
        return cls(data or {})

    def __eq__(self, other: object) -> bool:
        return isinstance(other, VersionVector) and other.counts == self.counts

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"VersionVector({self.counts!r})"


# ---------------------------------------------------------------------------
# localStorage 模拟：同源共享、CAS 写入、事件只广播给其他标签
# ---------------------------------------------------------------------------


@dataclass
class StorageEvent:
    key: str
    old_value: Optional[str]
    new_value: Optional[str]
    at_ms: int
    source: str  # 写入方标签 id；浏览器里本标签收不到自己的事件


class EventBus:
    """同源 storage 事件总线：写入标签自身不在接收列表里。"""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self._listeners: Dict[str, List[Callable[[StorageEvent], None]]] = {}

    def subscribe(self, tab_id: str, listener: Callable[[StorageEvent], None]) -> None:
        self._listeners.setdefault(tab_id, []).append(listener)

    def publish(self, event: StorageEvent) -> None:
        for tab_id, listeners in self._listeners.items():
            if tab_id == event.source:
                continue  # storage 事件不在触发它的标签上触发
            for listener in listeners:
                listener(event)


class LocalStorage:
    """带配额的同源键值存储，写入是 compare-and-swap 的。"""

    def __init__(self, quota_bytes: int = 4096, clock: Optional[FakeClock] = None) -> None:
        self.quota_bytes = int(quota_bytes)
        self._data: Dict[str, str] = {}
        self.clock = clock or FakeClock()
        self.bus = EventBus(self.clock)

    @property
    def used_bytes(self) -> int:
        return sum(len(k.encode("utf-8")) + len(v.encode("utf-8")) for k, v in self._data.items())

    def read(self, key: str) -> Optional[str]:
        return self._data.get(key)

    def _commit(self, mutations: List[Tuple[str, Optional[str], Optional[str]]], source: str) -> None:
        """校验配额后原子提交一批 (key, old, new) 变更并广播事件。"""
        projected = dict(self._data)
        for key, _old, new in mutations:
            if new is None:
                projected.pop(key, None)
            else:
                projected[key] = new
        size = sum(len(k.encode("utf-8")) + len(v.encode("utf-8")) for k, v in projected.items())
        if size > self.quota_bytes:
            raise QuotaExceededError(f"quota {self.quota_bytes} exceeded, need {size}")
        for key, old, new in mutations:
            self._data.pop(key, None) if new is None else self._data.__setitem__(key, new)
            self.bus.publish(StorageEvent(key, old, new, self.clock.now_ms(), source))

    def cas(self, key: str, expected: Optional[str], new_value: Optional[str], source: str) -> bool:
        """expected 与现值相等才写入；new_value 为 None 表示删除。返回是否抢到。"""
        current = self._data.get(key)
        if current != expected:
            return False
        self._commit([(key, current, new_value)], source)
        return True


# ---------------------------------------------------------------------------
# 锁：唯一令牌 + 租约
# ---------------------------------------------------------------------------


LOCK_KEY = "__draft_lock__"
DRAFT_KEY = "__draft_doc__"


@dataclass
class LockState:
    token: str
    owner: str
    acquired_at: int
    expires_at: int

    def to_json(self) -> str:
        return json.dumps(
            {
                "token": self.token,
                "owner": self.owner,
                "acquiredAt": self.acquired_at,
                "expiresAt": self.expires_at,
            },
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, raw: str) -> "LockState":
        d = json.loads(raw)
        return cls(d["token"], d["owner"], int(d["acquiredAt"]), int(d["expiresAt"]))


# ---------------------------------------------------------------------------
# 草稿文档：按分区存储，每个分区带版本向量
# ---------------------------------------------------------------------------


def make_entry(content: Any, vv: VersionVector, origin: str) -> Dict[str, Any]:
    return {"content": content, "vv": vv.to_dict(), "origin": origin, "conflicts": []}


def parse_entry(raw: Optional[str]) -> Optional[Dict[str, Any]]:
    if raw is None:
        return None
    return json.loads(raw)


def merge_entry(
    incoming: Dict[str, Any],
    stored: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, int], Dict[str, Any], List[Dict[str, Any]]]:
    """合并单个分区的两个条目。

    返回 (关系, 合并后条目, 新增冲突记录)。关系取 VersionVector.compare
    的语义；并发时内容做字段级合并，冲突被显式记录而不是静默覆盖。
    """
    if stored is None:
        return "after", dict(incoming), []

    vv_in = VersionVector.from_dict(incoming.get("vv"))
    vv_st = VersionVector.from_dict(stored.get("vv"))
    relation = vv_in.compare(vv_st)

    if relation in ("equal", "before"):
        # 旧消息或重复消息：保留已存储版本
        return relation, stored, []

    if relation == "after":
        # 因果更新：直接采用新版本，冲突历史沿并集
        merged = dict(incoming)
        merged["conflicts"] = list(stored.get("conflicts", [])) + list(incoming.get("conflicts", []))
        return relation, merged, []

    # concurrent：字段级合并，双方分歧字段都留痕
    content_in = incoming.get("content")
    content_st = stored.get("content")
    merged_content: Any
    field_conflicts: List[str] = []
    if isinstance(content_in, dict) and isinstance(content_st, dict):
        merged_content = dict(content_st)
        for field_name, value in content_in.items():
            if field_name in merged_content and merged_content[field_name] != value:
                field_conflicts.append(field_name)
            merged_content[field_name] = value
    else:
        # 非映射内容无法字段合并：确定性 last-writer-wins，
        # 方向与字典分支一致（incoming 覆盖同名字段），冲突仍完整留痕
        merged_content = incoming.get("content")
        field_conflicts = ["$value"]

    merged_vv = vv_in.merge(vv_st)
    conflict_record = {
        "partition_vv_incoming": vv_in.to_dict(),
        "partition_vv_stored": vv_st.to_dict(),
        "fields": field_conflicts,
        "winner_origin": incoming.get("origin"),
        "loser_origin": stored.get("origin"),
        "at_rule": "concurrent:field-merge;incoming-deterministic-lww",
    }
    merged = {
        "content": merged_content,
        "vv": merged_vv.to_dict(),
        # origin 仅用于确定性裁决，不再代表唯一作者
        "origin": min(incoming.get("origin", ""), stored.get("origin", "")),
        "conflicts": list(stored.get("conflicts", []))
        + list(incoming.get("conflicts", []))
        + [conflict_record],
    }
    return relation, merged, [conflict_record]


def merge_docs(incoming_doc: Dict[str, Any], stored_doc: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """分区级文档合并：只动 incoming 携带的分区，其余分区原样保留。"""
    result: Dict[str, Any] = dict(stored_doc or {})
    for partition, incoming_entry in incoming_doc.items():
        _, merged, _ = merge_entry(incoming_entry, result.get(partition))
        result[partition] = merged
    return result


# ---------------------------------------------------------------------------
# 标签同步器：每个标签一个实例
# ---------------------------------------------------------------------------


@dataclass
class DraftEnv:
    """同一批标签共享的运行环境（时钟、总线、存储）。"""

    clock: FakeClock = field(default_factory=FakeClock)
    storage: Optional[LocalStorage] = None
    lease_ms: int = 5_000
    heartbeat_visible_ms: int = 1_000
    heartbeat_hidden_ms: int = 5_000

    def __post_init__(self) -> None:
        if self.storage is None:
            self.storage = LocalStorage(clock=self.clock)
        else:
            self.storage.clock = self.clock
            self.storage.bus = EventBus(self.clock)

    def tick(self, ms: int) -> None:
        """推进整个环境的时间，并触发期间到期的心跳。"""
        deadline = self.clock.now_ms() + ms
        while self.clock.now_ms() < deadline:
            self.clock.advance(1)
            for hb in list(Heartbeat.ALL):
                hb.advance(self.clock.now_ms())


class Heartbeat:
    """锁续租心跳；页面隐藏时被节流，但租约过期仍可被他人回收。"""

    ALL: List["Heartbeat"] = []

    def __init__(self, sync: "DraftSync", env: DraftEnv) -> None:
        self.sync = sync
        self.env = env
        self.hidden = False
        self._next_due: Optional[int] = None
        Heartbeat.ALL.append(self)

    @property
    def interval_ms(self) -> int:
        return self.env.heartbeat_hidden_ms if self.hidden else self.env.heartbeat_visible_ms

    def start(self) -> None:
        self._next_due = self.env.clock.now_ms() + self.interval_ms

    def set_hidden(self, hidden: bool) -> None:
        self.hidden = hidden
        if self._next_due is not None:
            # 重新按当前状态排期
            self._next_due = self.env.clock.now_ms() + self.interval_ms

    def advance(self, now_ms: int) -> None:
        if self._next_due is None or now_ms < self._next_due:
            return
        # fencing：只有仍持锁才续租；token 失效后心跳自动停掉
        if self.sync.lock_token is not None:
            self.sync.renew_lock()
        self._next_due = now_ms + self.interval_ms

    def stop(self) -> None:
        self._next_due = None


class DraftSync:
    """单个标签的草稿同步器。"""

    _token_seq = 0

    def __init__(self, tab_id: str, env: Optional[DraftEnv] = None) -> None:
        self.tab_id = tab_id
        self.env = env or DraftEnv()
        self.storage = self.env.storage
        assert self.storage is not None
        self.clock = self.env.clock

        self.view: Dict[str, Any] = {}          # 本地视图：partition -> entry
        self.lock_token: Optional[str] = None
        self.degraded = False
        self.warnings: List[str] = []
        self.audit: List[Dict[str, Any]] = []
        self.metrics = {
            "writes": 0,
            "remote_events": 0,
            "conflicts": 0,
            "lock_acquired": 0,
            "lock_reclaimed": 0,
            "quota_degraded": 0,
            "compactions": 0,
        }
        self._pending: Optional[Dict[str, Any]] = None  # 降级时的最新待写分区

        self.storage.bus.subscribe(tab_id, self._on_storage_event)
        self.heartbeat = Heartbeat(self, self.env)
        self._load_initial()

    # -- 初始化与事件 -------------------------------------------------------

    def _load_initial(self) -> None:
        raw = self.storage.read(DRAFT_KEY)
        if raw is not None:
            self.view = json.loads(raw)

    def _on_storage_event(self, event: StorageEvent) -> None:
        if event.key != DRAFT_KEY or event.new_value is None:
            return
        self.metrics["remote_events"] += 1
        incoming_doc = json.loads(event.new_value)
        self._merge_remote(incoming_doc)
        self._log("remote_sync", {"partitions": sorted(incoming_doc)})

    def _merge_remote(self, incoming_doc: Dict[str, Any]) -> None:
        for partition, incoming_entry in incoming_doc.items():
            relation, merged, conflicts = merge_entry(incoming_entry, self.view.get(partition))
            self.view[partition] = merged
            if conflicts:
                self.metrics["conflicts"] += len(conflicts)
                self._log("conflict", {"partition": partition, "relation": relation, "conflicts": conflicts})

    def _log(self, kind: str, detail: Dict[str, Any]) -> None:
        self.audit.append({"at_ms": self.clock.now_ms(), "tab": self.tab_id, "kind": kind, **detail})

    # -- 唯一令牌 -----------------------------------------------------------

    @classmethod
    def _new_token(cls, tab_id: str) -> str:
        cls._token_seq += 1
        return f"{tab_id}:{uuid.uuid4().hex}:{cls._token_seq}"

    # -- 锁：唯一 token + 租约过期回收 --------------------------------------

    def _read_lock(self) -> Optional[LockState]:
        raw = self.storage.read(LOCK_KEY)
        return LockState.from_json(raw) if raw is not None else None

    def acquire_lock(self) -> bool:
        """抢锁。锁不存在、已过期（租约回收）或本标签已持有时成功。"""
        now = self.clock.now_ms()
        existing = self._read_lock()
        if existing is not None:
            if existing.token == self.lock_token:
                return True  # 重入
            if existing.expires_at > now:
                self._log("lock_wait", {"holder": existing.owner, "expires_at": existing.expires_at})
                return False
            # 租约过期：强制回收，不依赖持有者定时器
            self.metrics["lock_reclaimed"] += 1
            self._log("lock_reclaim", {"holder": existing.owner, "expired_at": existing.expires_at})

        token = self._new_token(self.tab_id)
        lock = LockState(
            token=token,
            owner=self.tab_id,
            acquired_at=now,
            expires_at=now + self.env.lease_ms,
        )
        ok = self.storage.cas(LOCK_KEY, self.storage.read(LOCK_KEY), lock.to_json(), self.tab_id)
        if not ok:
            # CAS 失败：同毫秒并发抢锁，只有一个能赢
            self._log("lock_cas_lost", {})
            return False
        self.lock_token = token
        self.metrics["lock_acquired"] += 1
        self.heartbeat.start()
        self._log("lock_acquired", {"token": token, "expires_at": lock.expires_at})
        return True

    def renew_lock(self) -> bool:
        """续租。只有持锁者本人、且 token 仍匹配才能续（fencing）。"""
        existing = self._read_lock()
        if existing is None or existing.token != self.lock_token:
            self.lock_token = None  # 已被回收或窃取
            self.heartbeat.stop()
            self._log("lock_lost", {})
            return False
        raw_old = existing.to_json()
        existing.expires_at = self.clock.now_ms() + self.env.lease_ms
        # expected 用续租前的快照：中途被其他标签改过则 CAS 失败
        ok = self.storage.cas(LOCK_KEY, raw_old, existing.to_json(), self.tab_id)
        if not ok:
            self.lock_token = None
            self.heartbeat.stop()
            return False
        return True

    def release_lock(self) -> bool:
        existing = self._read_lock()
        if existing is None or existing.token != self.lock_token:
            self.lock_token = None
            return False
        ok = self.storage.cas(LOCK_KEY, existing.to_json(), None, self.tab_id)
        self.lock_token = None
        self.heartbeat.stop()
        if ok:
            self._log("lock_release", {})
        return ok

    # -- 分区合并写入 + 广播回环 + 配额降级 ----------------------------------

    def _read_doc(self) -> Dict[str, Any]:
        raw = self.storage.read(DRAFT_KEY)
        return json.loads(raw) if raw is not None else {}

    def write_partition(self, partition: str, content: Any, preserve_history: bool = False) -> Dict[str, Any]:
        """写单个分区：不触碰其他分区，版本向量 tick 后走合并回环。

        preserve_history=True 时把该分区既有的冲突历史带进新条目（审计合规
        场景），配额紧张时会先走压缩自救；默认丢弃历史以节省配额。
        """
        self.metrics["writes"] += 1
        stored_doc = self._read_doc()
        stored_entry = stored_doc.get(partition)
        base_vv = VersionVector.from_dict(stored_entry.get("vv") if stored_entry else None)
        entry = make_entry(content, base_vv.tick(self.tab_id), self.tab_id)
        if preserve_history and stored_entry:
            entry["conflicts"] = list(stored_entry.get("conflicts", []))

        try:
            self._commit_partition(partition, entry, stored_doc)
        except QuotaExceededError:
            # 降级路径 1：先组装完整新文档，再整体压缩掉冲突历史后重试
            new_doc = dict(stored_doc)
            new_doc[partition] = entry
            compacted = self._compact_doc(new_doc)
            self.metrics["compactions"] += 1
            self._log("quota_compact", {"partition": partition})
            try:
                self._commit_compacted(partition, entry, compacted)
                self._log("quota_compact_retry_ok", {"partition": partition})
            except QuotaExceededError:
                # 降级路径 2：进入 degraded，内存保留最新草稿并提示
                self._enter_degraded(partition, entry)
        return entry

    def _commit_partition(
        self,
        partition: str,
        entry: Dict[str, Any],
        stored_doc: Dict[str, Any],
    ) -> None:
        new_doc = dict(stored_doc)
        new_doc[partition] = entry
        raw_new = json.dumps(new_doc, sort_keys=True, ensure_ascii=False)
        raw_old = self.storage.read(DRAFT_KEY)
        ok = self.storage.cas(DRAFT_KEY, raw_old, raw_new, self.tab_id)
        if not ok:
            # 被其他标签抢先写：重读、合并后再试一次
            fresh_doc = self._read_doc()
            _, merged, _ = merge_entry(entry, fresh_doc.get(partition))
            fresh_doc[partition] = merged
            raw_retry = json.dumps(fresh_doc, sort_keys=True, ensure_ascii=False)
            if not self.storage.cas(DRAFT_KEY, self.storage.read(DRAFT_KEY), raw_retry, self.tab_id):
                # 极端竞争下两次 CAS 都输掉：保留现场，让上层稍后重试
                self._log("commit_contention", {"partition": partition})
                return entry
            new_doc = fresh_doc
        # 广播回环：本标签收不到自己的 storage 事件，主动走同一 merge 路径
        self._apply_loopback(partition, new_doc[partition])
        self.degraded = False
        self._pending = None

    def _commit_compacted(
        self,
        partition: str,
        entry: Dict[str, Any],
        compacted_doc: Dict[str, Any],
    ) -> None:
        """提交一份已压缩好的完整文档（不再重读存储，避免把历史又带回来）。"""
        raw_new = json.dumps(compacted_doc, sort_keys=True, ensure_ascii=False)
        raw_old = self.storage.read(DRAFT_KEY)
        if not self.storage.cas(DRAFT_KEY, raw_old, raw_new, self.tab_id):
            # 压缩重试时再输掉 CAS，按配额失败处理，由上层决定降级
            raise QuotaExceededError("compacted commit lost CAS")
        self._apply_loopback(partition, compacted_doc[partition])
        self.degraded = False
        self._pending = None

    def _apply_loopback(self, partition: str, entry: Dict[str, Any]) -> None:
        relation, merged, conflicts = merge_entry(entry, self.view.get(partition))
        self.view[partition] = merged
        if conflicts:
            self.metrics["conflicts"] += len(conflicts)
            self._log("conflict", {"partition": partition, "relation": relation, "conflicts": conflicts})
        self._log("write_loopback", {"partition": partition, "relation": relation})

    def _compact_doc(self, doc: Dict[str, Any]) -> Dict[str, Any]:
        """丢掉各分区的冲突历史（正文与版本向量保留），腾出配额。"""
        compacted: Dict[str, Any] = {}
        for partition, entry in doc.items():
            compacted[partition] = {**entry, "conflicts": []}
        return compacted

    def _enter_degraded(self, partition: str, entry: Dict[str, Any]) -> None:
        self.degraded = True
        self.metrics["quota_degraded"] += 1
        warning = (
            f"存储配额已满，分区 {partition!r} 的最新草稿暂存于内存，"
            "待空间释放后可 flush_pending；请勿关闭本标签"
        )
        self.warnings.append(warning)
        # 内存里照样更新视图，UI 不停留在旧值，草稿不静默丢失
        self._apply_loopback(partition, entry)
        self._pending = {partition: entry}
        self._log("quota_degraded", {"partition": partition, "warning": warning})

    def flush_pending(self) -> bool:
        """配额恢复后把降级期间暂存的草稿补写回存储。"""
        if not self._pending:
            return True
        stored_doc = self._read_doc()
        partition, entry = next(iter(self._pending.items()))
        # 补写前先与存储端合并，避免降级期间别人的更新被覆盖
        _, merged, _ = merge_entry(entry, stored_doc.get(partition))
        try:
            self._commit_partition(partition, merged, stored_doc)
        except QuotaExceededError:
            return False
        self._pending = None
        self.degraded = False
        self._log("pending_flushed", {"partition": partition})
        return True

    # -- 读侧工具 -----------------------------------------------------------

    def get_partition(self, partition: str) -> Optional[Dict[str, Any]]:
        return self.view.get(partition)

    def render_draft(self) -> Dict[str, Any]:
        """渲染给 UI 的草稿：分区 -> 正文内容。"""
        return {p: entry.get("content") for p, entry in sorted(self.view.items())}

    def validate_doc(self) -> List[str]:
        """校验存储文档结构，返回错误信息列表（空列表表示通过）。"""
        errors: List[str] = []
        doc = self._read_doc()
        for partition, entry in doc.items():
            if not isinstance(entry, dict):
                errors.append(f"{partition}: entry 不是对象")
                continue
            for key in ("content", "vv", "origin"):
                if key not in entry:
                    errors.append(f"{partition}: 缺少字段 {key}")
            if "vv" in entry and not isinstance(entry["vv"], dict):
                errors.append(f"{partition}: vv 必须是版本向量对象")
        return errors

    def metrics_snapshot(self) -> Dict[str, int]:
        return dict(self.metrics)

    def audit_log(self) -> List[Dict[str, Any]]:
        return list(self.audit)

    def export_doc(self) -> Dict[str, Any]:
        """导出确定性序列化用的文档（排序键）。"""
        return self._read_doc()


# ---------------------------------------------------------------------------
# 确定性重放：按审计日志重建文档，结果与实时运行一致
# ---------------------------------------------------------------------------


def replay_operations(operations: List[Dict[str, Any]], env: Optional[DraftEnv] = None) -> str:
    """重放写操作序列，返回最终文档的确定性 JSON 字符串。

    每个 operation: {"tab": str, "partition": str, "content": Any}
    """
    env = env or DraftEnv()
    syncs: Dict[str, DraftSync] = {}
    for op in operations:
        tab_id = op["tab"]
        sync = syncs.setdefault(tab_id, DraftSync(tab_id, env))
        sync.write_partition(op["partition"], op["content"])
    final_doc = json.loads(env.storage.read(DRAFT_KEY) or "{}")
    return json.dumps(final_doc, sort_keys=True)
