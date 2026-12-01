# pairwise-snap-layout-workspaces

## 领域

应用开发 / 多标签本地草稿同步

## 主题

窗口贴边吸附与工作区还原（脚手架命名）；实际实现的是**同源多标签共享
localStorage 草稿的并发同步引擎**。

## 故障与修复对照

| 原故障 | 修复机制 | 实现位置 |
| --- | --- | --- |
| 后写整份覆盖，前标签编辑消失 | 写入按分区合并 | `DraftSync.write_partition` / `merge_entry` |
| storage 事件在写入标签自身不触发，本标签显示旧值 | 同步按广播回环 | `EventBus`（只投递给其他标签）+ `DraftSync._apply_loopback` |
| 同毫秒时间戳锁被抢两次 | 锁按唯一令牌 | `DraftSync._new_token` / `acquire_lock`（uuid + 全局序列 + CAS） |
| 页面隐藏定时器节流，锁不释放 | 租约按过期回收 | `LockState.expires_at` + `acquire_lock` 强制回收 + `Heartbeat` |
| 配额写满抛错，草稿静默丢失 | 配额按降级提示 | 压缩重试 → `degraded` 状态 + 告警 + 内存 pending + `flush_pending` |
| 并发冲突无法判定 | 草稿按版本向量 | `VersionVector`（before/after/equal/concurrent）+ 字段级合并 + 冲突留痕 |

## 目录

- `desktop/__init__.py`
- `desktop/draft_sync.py`：同步引擎（时钟、事件总线、localStorage、版本向量、锁与租约、配额降级、重放）
- `desktop/snaplayout.py`：15 个脚手架契约函数，作为引擎能力的门面
- `tests/test_snaplayout.py`：15 个原始参数化契约用例
- `tests/test_draft_sync.py`：六个修复机制的 25 个专项用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

当前状态：40 个用例全部通过（15 契约 + 25 专项）。

## 设计要点

- **浏览器语义保真**：`LocalStorage` 的 storage 事件只投递给其他标签，
  写入方靠本地回环走同一条 merge 路径更新视图，因此本标签不会停留旧值。
- **锁不依赖定时器活性**：锁带 `expiresAt` 租约，任何标签都能回收过期锁；
  心跳只负责续租，页面隐藏时拉长间隔，fencing 令牌保证失效心跳不能续租。
- **写入原子性**：所有存储变更走 compare-and-swap，配额失败时存储端保持
  写入前的完整文档，不出现半截状态。
- **冲突不静默**：版本向量判定因果/并发；并发时字典内容字段级合并、标量
  内容确定性 last-writer-wins，两种情况都持久化冲突记录。
- **确定性**：`replay_operations` 按操作序列重建文档，排序键序列化，
  重放结果逐字节一致。
