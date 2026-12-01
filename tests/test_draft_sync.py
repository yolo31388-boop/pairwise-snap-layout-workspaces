"""六个修复机制的专项测试，每个用例对应题面的一个故障场景。"""

import json

import pytest

from desktop.draft_sync import (
    DRAFT_KEY,
    LOCK_KEY,
    DraftEnv,
    DraftSync,
    FakeClock,
    Heartbeat,
    LocalStorage,
    LockState,
    QuotaExceededError,
    VersionVector,
    merge_docs,
    merge_entry,
    replay_operations,
)


@pytest.fixture(autouse=True)
def _reset_heartbeat_registry():
    yield
    Heartbeat.ALL.clear()


@pytest.fixture
def env():
    clock = FakeClock(10_000)
    return DraftEnv(clock=clock, storage=LocalStorage(quota_bytes=8192, clock=clock))


# ---------------------------------------------------------------------------
# 修复 1：写入按分区合并 —— 两个标签各写各的分区，互不整份覆盖
# ---------------------------------------------------------------------------


class TestPartitionMerge:
    def test_two_tabs_different_partitions_both_survive(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)

        a.write_partition("title", {"text": "A 的标题"})
        b.write_partition("body", {"text": "B 的正文"})

        # 存储端是一份按分区合并的文档，两个分区都在
        doc = json.loads(env.storage.read(DRAFT_KEY))
        assert set(doc) == {"title", "body"}
        assert doc["title"]["content"] == {"text": "A 的标题"}
        assert doc["body"]["content"] == {"text": "B 的正文"}

    def test_merge_docs_only_touches_carried_partitions(self):
        stored = {
            "keep": {"content": 1, "vv": {"t1": 1}, "origin": "t1", "conflicts": []},
        }
        incoming = {
            "new": {"content": 2, "vv": {"t2": 1}, "origin": "t2", "conflicts": []},
        }
        merged = merge_docs(incoming, stored)
        assert merged["keep"] == stored["keep"]
        assert merged["new"] == incoming["new"]


# ---------------------------------------------------------------------------
# 修复 2：同步按广播回环 —— 本标签收不到自身 storage 事件，但视图仍是新值
# ---------------------------------------------------------------------------


class TestBroadcastLoopback:
    def test_storage_event_never_fires_on_writing_tab(self, env):
        seen = []
        env.storage.bus.subscribe("tab-a", lambda e: seen.append(e))
        a = DraftSync("tab-a", env)
        a.write_partition("body", {"text": "self"})
        # 浏览器语义：写入方不收到自己的事件
        assert seen == []

    def test_writing_tab_view_is_fresh_without_self_event(self, env):
        a = DraftSync("tab-a", env)
        a.write_partition("body", {"text": "fresh"})
        assert a.get_partition("body")["content"] == {"text": "fresh"}
        assert a.render_draft() == {"body": {"text": "fresh"}}

    def test_other_tab_receives_event_and_merges(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.write_partition("body", {"text": "from-a"})
        # b 通过 storage 事件同步，视图与存储一致
        assert b.render_draft() == {"body": {"text": "from-a"}}
        assert b.metrics["remote_events"] == 1

    def test_event_does_not_loop_back_but_state_converges_both_tabs(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.write_partition("p", {"n": 1})
        b.write_partition("p", {"n": 2})
        # 两边最终收敛到同一份存储文档
        assert a.view["p"]["vv"] == b.view["p"]["vv"]
        assert a.export_doc() == b.export_doc()


# ---------------------------------------------------------------------------
# 修复 3：锁按唯一令牌 —— 同一毫秒抢两次，只有一个持锁，token 互不相同
# ---------------------------------------------------------------------------


class TestUniqueTokenLock:
    def test_same_millisecond_only_one_holder(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        assert env.clock.now_ms() == 10_000

        assert a.acquire_lock() is True
        assert b.acquire_lock() is False  # 同一毫秒，租约未到
        assert a.lock_token is not None and b.lock_token is None

        lock = LockState.from_json(env.storage.read(LOCK_KEY))
        assert lock.token == a.lock_token
        assert lock.owner == "tab-a"

    def test_tokens_are_globally_unique(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.acquire_lock()
        a.release_lock()
        b.acquire_lock()
        # 即使时间戳完全相同，两次锁的 token 也不可能相等
        assert a.lock_token is None
        first_token = LockState.from_json(env.storage.read(LOCK_KEY)).token
        b.release_lock()
        a.acquire_lock()
        second_token = LockState.from_json(env.storage.read(LOCK_KEY)).token
        assert first_token != second_token

    def test_release_requires_matching_token(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.acquire_lock()
        # b 没持锁，不能替别人释放
        assert b.release_lock() is False
        assert env.storage.read(LOCK_KEY) is not None
        assert a.release_lock() is True
        assert env.storage.read(LOCK_KEY) is None


# ---------------------------------------------------------------------------
# 修复 4：租约按过期回收 —— 隐藏标签被节流也不会让别人永远等
# ---------------------------------------------------------------------------


class TestLeaseReclaim:
    def test_expired_lock_is_reclaimable_without_holder_timer(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.acquire_lock()

        # a 的页面隐藏，定时器被节流到几乎不跑；只推进时钟
        a.heartbeat.set_hidden(True)
        env.clock.advance(env.lease_ms + 1)

        # b 看到租约过期，强制回收
        assert b.acquire_lock() is True
        assert b.metrics["lock_reclaimed"] == 1
        assert LockState.from_json(env.storage.read(LOCK_KEY)).owner == "tab-b"

    def test_heartbeat_renews_while_visible(self, env):
        a = DraftSync("tab-a", env)
        a.acquire_lock()
        first_expiry = LockState.from_json(env.storage.read(LOCK_KEY)).expires_at
        # 可见状态下推进一个心跳周期，租约被续期
        env.tick(env.heartbeat_visible_ms)
        renewed = LockState.from_json(env.storage.read(LOCK_KEY))
        assert renewed.expires_at > first_expiry
        assert renewed.token == a.lock_token

    def test_hidden_heartbeat_uses_longer_interval(self, env):
        a = DraftSync("tab-a", env)
        a.acquire_lock()
        a.heartbeat.set_hidden(True)
        assert a.heartbeat.interval_ms == env.heartbeat_hidden_ms
        expiry_before = LockState.from_json(env.storage.read(LOCK_KEY)).expires_at
        # 只推进可见心跳周期：隐藏下不该续租
        env.tick(env.heartbeat_visible_ms)
        assert LockState.from_json(env.storage.read(LOCK_KEY)).expires_at == expiry_before

    def test_stale_heartbeat_cannot_renew_after_lock_reclaimed(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.acquire_lock()
        stale_token = a.lock_token
        env.clock.advance(env.lease_ms + 1)
        b.acquire_lock()  # 回收
        # a 的心跳还挂着，但 fencing 判定它已失去锁，续租失败
        assert a.renew_lock() is False
        assert a.lock_token is None
        assert LockState.from_json(env.storage.read(LOCK_KEY)).token != stale_token


# ---------------------------------------------------------------------------
# 修复 5：配额按降级提示 —— 写满不静默丢稿
# ---------------------------------------------------------------------------


class TestQuotaDegradation:
    def test_quota_error_enters_degraded_with_warning_and_pending(self):
        small = LocalStorage(quota_bytes=200, clock=FakeClock(0))
        env = DraftEnv(clock=FakeClock(0), storage=small)
        sync = DraftSync("tab-q", env)

        sync.write_partition("p1", {"blob": "x" * 60})
        sync.write_partition("p2", {"blob": "y" * 60})  # 超限

        assert sync.degraded is True
        assert sync.warnings, "必须给用户明确的降级提示"
        assert any("配额" in w for w in sync.warnings)
        # 最新草稿留在内存 pending，没有静默丢失
        assert sync._pending is not None
        assert sync.render_draft()["p2"] == {"blob": "y" * 60}
        assert sync.metrics["quota_degraded"] == 1

    def test_flush_pending_after_space_freed(self):
        small = LocalStorage(quota_bytes=200, clock=FakeClock(0))
        env = DraftEnv(clock=FakeClock(0), storage=small)
        sync = DraftSync("tab-q", env)
        sync.write_partition("p1", {"blob": "x" * 60})
        sync.write_partition("p2", {"blob": "y" * 60})
        assert sync.degraded is True

        small.quota_bytes = 4096  # 用户清出空间
        assert sync.flush_pending() is True
        assert sync.degraded is False
        # 补写后存储端也能读到 p2
        assert json.loads(small.read(DRAFT_KEY))["p2"]["content"] == {"blob": "y" * 60}

    def test_failed_write_is_atomic_no_partial_doc(self):
        small = LocalStorage(quota_bytes=120, clock=FakeClock(0))
        env = DraftEnv(clock=FakeClock(0), storage=small)
        sync = DraftSync("tab-q", env)
        sync.write_partition("p1", {"blob": "x" * 30})
        good_doc = small.read(DRAFT_KEY)
        sync.write_partition("p2", {"blob": "z" * 200})
        # 失败后存储仍是写入前的完整文档，没有半截状态
        assert small.read(DRAFT_KEY) == good_doc

    def test_compaction_retry_can_recover(self):
        # 文档带冲突历史；配额卡到"首次提交超限、压缩历史后重试成功"的区间
        clock = FakeClock(0)
        storage = LocalStorage(quota_bytes=4096, clock=clock)
        env = DraftEnv(clock=clock, storage=storage)
        a = DraftSync("tab-a", env)

        conflict_heavy = {
            "p": {
                "content": {"f": 1},
                "vv": {"tab-a": 1, "tab-b": 1},
                "origin": "tab-a",
                "conflicts": [
                    {
                        "fields": ["f"],
                        "partition_vv_incoming": {"tab-b": 1},
                        "partition_vv_stored": {"tab-a": 1},
                        "winner_origin": "tab-b",
                        "loser_origin": "tab-a",
                        "at_rule": "concurrent:field-merge;incoming-deterministic-lww",
                    }
                ],
            }
        }
        storage.cas(DRAFT_KEY, None, json.dumps(conflict_heavy, sort_keys=True), "seeder")
        a._load_initial()

        # 新正文保持与原正文同尺寸，唯一变量就是历史还在不在
        new_content = {"f": 2}
        stored_doc = a.export_doc()
        attempted = dict(stored_doc)
        attempted["p"] = {
            "content": new_content,
            "vv": {"tab-a": 2, "tab-b": 1},
            "origin": "tab-a",
            "conflicts": list(stored_doc["p"]["conflicts"]),
        }
        first_attempt_size = len(
            json.dumps(attempted, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ) + len(DRAFT_KEY)
        compacted_size = (
            len(json.dumps(a._compact_doc(attempted), sort_keys=True, ensure_ascii=False).encode("utf-8"))
            + len(DRAFT_KEY)
        )
        storage.quota_bytes = compacted_size + 4
        assert storage.quota_bytes < first_attempt_size  # 首次必然超限

        before = a.metrics["compactions"]
        a.write_partition("p", new_content, preserve_history=True)
        assert a.metrics["compactions"] == before + 1
        assert a.degraded is False  # 压缩重试救回，没有进入降级
        assert a.validate_doc() == []
        assert a.export_doc()["p"]["content"] == new_content


# ---------------------------------------------------------------------------
# 修复 6：草稿按版本向量 —— 并发更新可判定、可合并、留冲突痕
# ---------------------------------------------------------------------------


class TestVersionVectorDraft:
    def test_causal_order_uses_vector_not_wallclock(self):
        v1 = VersionVector({"a": 1})
        v2 = VersionVector({"a": 2})
        assert v1.compare(v2) == "before"
        assert v2.compare(v1) == "after"
        assert v1.compare(VersionVector({"a": 1})) == "equal"

    def test_concurrent_updates_are_detected_and_field_merged(self):
        # 两个真正分叉的向量：stored 走了 a，incoming 走了 b，互有大小 -> 并发
        base = {"content": {"f1": 1, "f2": 1}, "vv": {"a": 2, "b": 1}, "origin": "a", "conflicts": []}
        incoming = {"content": {"f1": 99}, "vv": {"a": 1, "b": 2}, "origin": "b", "conflicts": []}
        relation, merged, conflicts = merge_entry(incoming, base)
        assert relation == "concurrent"
        assert merged["content"] == {"f1": 99, "f2": 1}  # 字段级合并，f2 没丢
        assert len(conflicts) == 1 and conflicts[0]["fields"] == ["f1"]
        assert merged["vv"] == {"a": 2, "b": 2}

    def test_concurrent_full_overwrite_no_longer_silent(self):
        # 标量整值并发：无法字段合并，按 origin 字典序确定性裁决
        stored = {"content": "old", "vv": {"a": 1}, "origin": "a", "conflicts": []}
        incoming = {"content": "new", "vv": {"b": 1}, "origin": "b", "conflicts": []}
        relation, merged, conflicts = merge_entry(incoming, stored)
        assert relation == "concurrent"
        assert conflicts, "并发整份覆盖必须留痕，不能静默消失"
        assert merged["content"] == "new"  # b < a，incoming 胜出
        assert conflicts[0]["fields"] == ["$value"]

    def test_concurrent_dict_value_conflict_records_field_name(self):
        stored = {"content": {"v": "old"}, "vv": {"a": 1}, "origin": "a", "conflicts": []}
        incoming = {"content": {"v": "new"}, "vv": {"b": 1}, "origin": "b", "conflicts": []}
        relation, merged, conflicts = merge_entry(incoming, stored)
        assert relation == "concurrent"
        assert conflicts[0]["fields"] == ["v"]
        assert merged["content"] == {"v": "new"}  # b < a，incoming 胜出

    def test_two_tabs_concurrent_edit_records_conflict_and_converges(self):
        # 两个标签离线各自编辑（各自独立存储），重新连上后按版本向量汇合
        clock = FakeClock(0)
        storage_a = LocalStorage(quota_bytes=4096, clock=clock)
        storage_b = LocalStorage(quota_bytes=4096, clock=clock)
        a = DraftSync("tab-a", DraftEnv(clock=clock, storage=storage_a))
        b = DraftSync("tab-b", DraftEnv(clock=clock, storage=storage_b))
        a.write_partition("doc", {"title": "t", "body": "from-a"})
        b.write_partition("doc", {"title": "t", "body": "from-b"})

        # 同步汇合：a 的视图合并 b 的离线文档
        a._merge_remote(b.export_doc())
        entry = a.view["doc"]
        assert entry["conflicts"], "并发整份覆盖必须留痕，不能静默消失"
        assert a.metrics["conflicts"] == 1
        # 字段级合并：未分歧的 title 保留，分歧的 body 按确定性 LWW 收敛
        assert entry["content"]["title"] == "t"
        assert entry["content"]["body"] == "from-b"
        assert entry["vv"] == {"tab-a": 1, "tab-b": 1}

    def test_old_message_is_ignored_not_applied(self):
        newer = {"content": {"v": 2}, "vv": {"a": 2}, "origin": "a", "conflicts": []}
        older = {"content": {"v": 1}, "vv": {"a": 1}, "origin": "a", "conflicts": []}
        relation, merged, _ = merge_entry(older, newer)
        assert relation == "before"
        assert merged == newer


# ---------------------------------------------------------------------------
# 综合：确定性重放
# ---------------------------------------------------------------------------


class TestReplay:
    def test_replay_is_byte_for_byte_deterministic(self, env):
        ops = [
            {"tab": "t1", "partition": "a", "content": {"v": 1}},
            {"tab": "t2", "partition": "a", "content": {"v": 2}},
            {"tab": "t1", "partition": "b", "content": {"v": 3}},
            {"tab": "t2", "partition": "b", "content": {"v": 4}},
        ]
        r1 = replay_operations([dict(o) for o in ops])
        r2 = replay_operations([dict(o) for o in ops])
        assert r1 == r2
        doc = json.loads(r1)
        assert set(doc) == {"a", "b"}

    def test_audit_log_covers_writes_locks_and_reclaims(self, env):
        a = DraftSync("tab-a", env)
        b = DraftSync("tab-b", env)
        a.acquire_lock()
        env.clock.advance(env.lease_ms + 1)
        b.acquire_lock()
        a.write_partition("p", {"v": 1})
        kinds = {row["kind"] for row in a.audit_log() + b.audit_log()}
        assert {"lock_acquired", "lock_reclaim", "write_loopback"} <= kinds
