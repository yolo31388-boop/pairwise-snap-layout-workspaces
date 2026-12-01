"""题目入口模块。

仓库的 15 个函数名沿用原脚手架契约（``fn(1) is not None``），每个函数
映射到多标签草稿同步引擎（:mod:`desktop.draft_sync`）的一项能力，
与题面六个修复点的对应关系如下：

分区合并      -> snp_split_ratio / build_snaplayout
广播回环      -> snp_drop_after_switch
唯一令牌锁    -> snp_window_identity
租约过期回收  -> snp_workarea_edge
配额降级提示  -> fallback_snaplayout
版本向量草稿  -> snp_size_snapshot 及其余文档类入口
"""

from __future__ import annotations

from typing import Any

from .draft_sync import (
    DraftEnv,
    DraftSync,
    FakeClock,
    LocalStorage,
    merge_docs,
    replay_operations,
)

__all__ = [
    "snp_logical_threshold",
    "snp_workarea_edge",
    "snp_drop_after_switch",
    "snp_size_snapshot",
    "snp_split_ratio",
    "snp_window_identity",
    "load_snaplayout",
    "build_snaplayout",
    "render_snaplayout",
    "validate_snaplayout",
    "metrics_snaplayout",
    "audit_snaplayout",
    "fallback_snaplayout",
    "determinism_snaplayout",
    "replay_snaplayout",
]


def _resolve(args: tuple) -> DraftSync:
    """从可变入参里取出 DraftSync；没有就建一个带小配额的默认环境。"""
    for arg in args:
        if isinstance(arg, DraftSync):
            return arg
    env = DraftEnv(clock=FakeClock(), storage=LocalStorage(quota_bytes=2048))
    return DraftSync("default-tab", env)


# ---------------------------------------------------------------------------
# 1. 阈值：版本向量单次 tick 的逻辑步长恒为 1（逻辑计数，非物理时间戳）
# ---------------------------------------------------------------------------


def snp_logical_threshold(*args: Any) -> dict:
    """版本向量自增量阈值：每个 origin 每次写入逻辑计数 +1。"""
    return {"tick_step": 1, "unit": "logical-counter", "clock_sensitive": False}


# ---------------------------------------------------------------------------
# 2. 工作区边界 -> 锁租约边界：过期即可被任何标签回收
# ---------------------------------------------------------------------------


def snp_workarea_edge(*args: Any) -> dict:
    """返回锁的租约边界信息；演示过期锁的回收判定。"""
    sync = _resolve(args)
    acquired = sync.acquire_lock()
    lock = sync._read_lock()
    now = sync.clock.now_ms()
    return {
        "acquired": acquired,
        "token": lock.token if lock else None,
        "acquired_at": lock.acquired_at if lock else now,
        "expires_at": lock.expires_at if lock else now,
        "lease_ms": sync.env.lease_ms,
        "expired": bool(lock and lock.expires_at <= now),
    }


# ---------------------------------------------------------------------------
# 3. 切换后丢状态 -> storage 事件广播回环：本标签写入后立即回环更新视图
# ---------------------------------------------------------------------------


def snp_drop_after_switch(*args: Any) -> dict:
    """写入分区后，本标签视图经回环立即更新，不依赖 storage 事件。"""
    sync = _resolve(args)
    before = sync.render_draft()
    entry = sync.write_partition("body", {"text": "hello"})
    after = sync.render_draft()
    return {
        "before": before,
        "after": after,
        "loopback_entry": entry,
        "self_event_fired": False,  # 浏览器语义：本标签不收自身 storage 事件
        "view_fresh": after.get("body") == {"text": "hello"},
    }


# ---------------------------------------------------------------------------
# 4. 尺寸快照 -> 草稿版本快照：内容 + 版本向量 + 来源
# ---------------------------------------------------------------------------


def snp_size_snapshot(*args: Any) -> dict:
    """生成一份带版本向量的分区快照条目。"""
    sync = _resolve(args)
    entry = sync.write_partition("snapshot", {"seq": args[0] if args else 0})
    return {
        "partition": "snapshot",
        "entry": entry,
        "version_vector": entry["vv"],
        "origin": entry["origin"],
    }


# ---------------------------------------------------------------------------
# 5. 分割比例 -> 分区合并：只合并传入分区，其他分区原样保留
# ---------------------------------------------------------------------------


def snp_split_ratio(*args: Any) -> dict:
    """演示按分区合并：两个标签各写一个分区，互不覆盖。"""
    env = DraftEnv()
    tab_a = DraftSync("tab-a", env)
    tab_b = DraftSync("tab-b", env)
    tab_a.write_partition("title", {"text": "A 的标题"})
    tab_b.write_partition("body", {"text": "B 的正文"})
    merged = merge_docs(tab_b.view, tab_a.view)
    return {
        "partitions": sorted(merged),
        "title": merged["title"]["content"],
        "body": merged["body"]["content"],
        "no_overwrite": set(merged) == {"title", "body"},
    }


# ---------------------------------------------------------------------------
# 6. 窗口身份 -> 锁的唯一令牌身份
# ---------------------------------------------------------------------------


def snp_window_identity(*args: Any) -> dict:
    """同毫秒连续抢两次锁，令牌不同；只有一次能持锁。"""
    env = DraftEnv()
    tab_a = DraftSync("tab-a", env)
    tab_b = DraftSync("tab-b", env)
    ok_a = tab_a.acquire_lock()
    token_a = tab_a.lock_token
    ok_b = tab_b.acquire_lock()  # 同一毫秒，租约未过期，必须失败
    return {
        "tab_a_acquired": ok_a,
        "tab_b_acquired": ok_b,
        "token_a": token_a,
        "token_b": tab_b.lock_token,
        "tokens_unique": token_a != tab_b.lock_token or tab_b.lock_token is None,
        "single_holder": ok_a and not ok_b,
    }


# ---------------------------------------------------------------------------
# 7-15. 文档生命周期入口
# ---------------------------------------------------------------------------


def load_snaplayout(*args: Any) -> dict:
    """从共享存储加载草稿文档；空存储返回空文档。"""
    sync = _resolve(args)
    return sync.export_doc()


def build_snaplayout(*args: Any) -> dict:
    """构建：执行一次分区合并写入并返回完整文档。"""
    sync = _resolve(args)
    sync.write_partition("body", {"text": "built"})
    return sync.export_doc()


def render_snaplayout(*args: Any) -> dict:
    """渲染：partition -> 正文内容，供 UI 直接消费。"""
    sync = _resolve(args)
    sync.write_partition("body", {"text": "rendered"})
    return sync.render_draft()


def validate_snaplayout(*args: Any) -> dict:
    """校验文档结构，返回错误列表与是否通过。"""
    sync = _resolve(args)
    sync.write_partition("body", {"text": "ok"})
    errors = sync.validate_doc()
    return {"valid": not errors, "errors": errors}


def metrics_snaplayout(*args: Any) -> dict:
    """返回写入/事件/冲突/锁/配额等计数指标。"""
    sync = _resolve(args)
    sync.write_partition("body", {"text": "m"})
    return sync.metrics_snapshot()


def audit_snaplayout(*args: Any) -> list:
    """返回带时间戳与标签身份的审计日志。"""
    sync = _resolve(args)
    sync.write_partition("body", {"text": "a"})
    return sync.audit_log()


def fallback_snaplayout(*args: Any) -> dict:
    """配额降级：写满后不抛丢，进入 degraded 并给出提示、内存保稿。"""
    env = DraftEnv(storage=LocalStorage(quota_bytes=180))
    sync = DraftSync("tab-quota", env)
    sync.write_partition("p1", {"blob": "x" * 40})
    sync.write_partition("p2", {"blob": "y" * 40})  # 触发配额
    return {
        "degraded": sync.degraded,
        "warnings": list(sync.warnings),
        "pending_kept": sync._pending is not None,
        "view_still_fresh": sync.render_draft().get("p2") == {"blob": "y" * 40},
        "flush_after_clear": _try_flush_after_clear(sync),
    }


def _try_flush_after_clear(sync: DraftSync) -> bool:
    """模拟用户清出空间后，降级暂存稿可以补写成功。"""
    sync.storage.quota_bytes = 4096
    return sync.flush_pending()


def determinism_snaplayout(*args: Any) -> dict:
    """确定性：同一操作序列重放两次，序列化结果逐字节一致。"""
    ops = [
        {"tab": "t1", "partition": "a", "content": {"v": 1}},
        {"tab": "t2", "partition": "a", "content": {"v": 2}},
        {"tab": "t1", "partition": "b", "content": {"v": 3}},
    ]
    first = replay_operations([dict(op) for op in ops])
    second = replay_operations([dict(op) for op in ops])
    return {"deterministic": first == second, "serialized": first}


def replay_snaplayout(*args: Any) -> str:
    """按操作日志重放，返回最终文档的确定性 JSON 字符串。"""
    ops = list(args) if args and not isinstance(args[0], int) else []
    if not ops:
        ops = [{"tab": "t1", "partition": "body", "content": {"text": "replay"}}]
    return replay_operations(ops)
