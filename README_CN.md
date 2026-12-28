<h1 align="center">tmd-grammers</h1>

<p align="center">
  <a href="https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml"><img alt="Engine CI" src="https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml/badge.svg?branch=dev"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/pyproject.toml"><img alt="CPython 3.11 to 3.15" src="https://img.shields.io/badge/Python-3.11%E2%80%933.15-3776AB?logo=python&logoColor=white"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-002-user-ipc.md"><img alt="IPC v2" src="https://img.shields.io/badge/IPC-v2-00796B"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/License-MIT-blue"></a>
</p>

<h3 align="center">
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/README.md">English</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader">主项目</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader/discussions/categories/ideas">功能建议</a><span> · </span>
  <a href="https://github.com/tangyoha/tmd-grammers/issues">报告问题</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader/discussions">讨论</a><span> · </span>
  <a href="https://t.me/TeegramMediaDownload">Telegram 社区</a>
</h3>

<br />

## 项目简介

**tmd-grammers** 让 Python 应用通过异步接口操作 Telegram 用户账号。一个 wheel 包含 Python SDK 和 Rust 引擎。引擎作为子进程常驻，多次请求共用一对标准输入输出管道，无需监听本地端口。

**想按频道和消息号下载，或通过 Bot 发命令？** 请从 [Telegram Media Downloader](https://github.com/tangyoha/telegram_media_downloader) 开始。主程序 3.0.0 候选版使用 `tmd-grammers 0.7.0`。以下说明适用于单独安装引擎或将它接入自己的程序。

| 组件 | 负责的功能 |
| --- | --- |
| [Telegram Media Downloader](https://github.com/tangyoha/telegram_media_downloader) | 配置、Bot 命令、过滤、队列、进度、Web 界面和本地业务状态 |
| [tmd-grammers](https://github.com/tangyoha/tmd-grammers) | 用户登录、聊天记录、相册、讨论、权限、下载和以用户身份发送消息 |
| [grammers-tmd](https://github.com/tangyoha/grammers-tmd) | 基于 [Grammers](https://codeberg.org/Lonami/grammers) 0.12.0 的 MTProto 实现，固定到指定提交，使用 Telegram Layer 233 |

## 安装

在虚拟环境中使用 **CPython 3.11–3.15**。根据操作系统和 CPU 选择 wheel。包内已包含原生程序，安装时无需 Rust 工具链。

| 操作系统 | CPU | 要求 |
| --- | --- | --- |
| Windows | x86-64 | 64 位 Python |
| Linux | x86-64、ARM64 | glibc 2.28 或更高版本 |
| macOS | Intel、Apple 芯片 | macOS 11 或更高版本，同时满足所选 Python 版本的要求 |

### 安装候选版本

1. 从同一次已审核的 [引擎构建](https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml) 中下载两个产物。`tmd-wheels` 包含各平台的 wheel，`tmd-native` 包含 `SHA256SUMS`。
2. 将对应平台 wheel 的 SHA-256 与 `SHA256SUMS` 中的同名记录比对。确认一致后，把 wheel 放到 `wheelhouse/`。
3. 激活虚拟环境，运行以下命令。

```console
python -m pip install --only-binary=:all: --no-index --find-links=wheelhouse tmd-grammers==0.7.2
python -c "from importlib.metadata import version; print(version('tmd-grammers'))"
```

确认 PyPI 已有 `0.7.2` 后，可以省略 `--no-index --find-links=wheelhouse`。本项目只提供平台对应的 wheel。自行实现 IPC v2 的应用可单独使用 `tdl-rust-*.zip` 中的程序。

## 配置

### 首次登录

使用下载器时，可启用管理网页，在浏览器中选择扫码或手机号登录。首次登录需要 Telegram 应用的 API ID 和 API Hash。两种方式都支持两步验证。授权完成后，网页、配置任务与 Bot 共享同一个 Rust 用户会话。

在交互式终端中也可以单独用手机号登录。以下例子使用本地 SOCKS5 端口。直连时省略 `--proxy-port 7897`。

```console
python -m tmd_grammers.login --proxy-port 7897
```

安装 `ruamel.yaml` 后，可用 `python -m tmd_grammers.login --config config.yaml` 读取 `api_id`、`api_hash`、可选的 `telegram_user_id` 和 `proxy`。SDK 使用 `LoginPipe` 与独立的 `--login` 进程通信。应用凭证、代理口令、验证码和两步验证密码通过标准输入传递。请勿记录协议帧或提交授权文件。

已有凭证时直接启动下载器。登录命令会拒绝覆盖已有凭证。每个配置目录同时只允许一个用户主连接。Bot 使用独立身份，用户授权不要复制给 Pyrogram。

### 重启后复用登录状态

| 系统 | 默认配置目录 | 需要保留的文件 |
| --- | --- | --- |
| Windows | `%USERPROFILE%\.telegram_media_downloader\default` | `grammers.dpapi`，由当前 Windows 用户的 DPAPI 保护 |
| Linux 和 macOS | `$HOME/.telegram_media_downloader/default` | `grammers.vault` 和配套的 `profile.key` |

- Linux 和 macOS 可用绝对路径 `TMD_PROFILE_DIR`、`TMD_KEY_FILE` 分开指定配置目录和密钥文件。目录权限设为 `0700`，文件设为 `0600`。密文和密钥应分开备份。若密钥丢失，需恢复原密钥才能启动。
- 跨系统或更换 Windows 用户时请独立登录。不要复制同一份授权并发登录。
- 首次绑定后保留下载器的 `sessions/user-v2.db`。它记录账号和应用绑定关系、发送回执及监听进度。
- `proxy` 支持 `scheme`、`hostname`、`port` 与可选的 `username`、`password`。SOCKS5 和 HTTP CONNECT 支持用户名和密码。SOCKS4 仅支持用户 ID。`None` 表示直连。

## 使用方法

下面的只读示例会打印公开频道最近最多五条消息的 ID。运行前请先关闭占用同一配置目录的下载器。在自己的应用中，可在整个运行期间复用一个 `UserClient`。

```python
import asyncio
from pathlib import Path

from tmd_grammers import UserClient


async def main():
    root = Path("downloads")
    root.mkdir(exist_ok=True)
    async with UserClient(root, proxy="socks5://127.0.0.1:7897") as user:
        channel = await user.resolve_chat("telegram")
        async for message in user.history(channel["id"], ascending=False, limit=5):
            print(message["id"])


if __name__ == "__main__":
    asyncio.run(main())
```

### 下载调度

默认的 `schedule="priority"` 允许最多四个文件同时处于下载状态。每个数据中心优先为队首可执行文件派发分片。该文件没有可派发的分片时，下一个文件可以使用空闲连接。所有数据中心共享账号级限流。

| 参数或行为 | 说明 |
| --- | --- |
| `schedule="single"` | 一次下载一个文件，沿用相同的自适应调度。每个进程只选一种模式。 |
| `connections` | 每个媒体数据中心最多 8 条连接。缺少媒体路由时，普通连接上限为 1。可用 `connections=2` 降低上限。 |
| 请求窗口 | 每片 128 KiB。每条连接从 4 片起步，最多增至 16 片。全账号最多 128 片在途。 |
| 续传和空闲回收 | 兼容 128、256、512 KiB 的断点记录。空闲 15 秒后回收下载连接，保留有效授权和会话数量，重置窗口。 |

### 进度与故障恢复

`await user.status(restart=False)` 只查询已有进程，返回当前下载数、连接数和窗口等信息。查询不会启动新进程。

| 指标 | 含义 |
| --- | --- |
| `rps` | 最近一秒发出的文件请求数 |
| `part_retries` / `session_replays` | 分片重试次数和协议层补发次数，分开统计 |
| `flood_waits` / `cooldown_ms` | 账号累计等待次数和剩余冷却毫秒数 |

进程重启会重置计数，已持久化的冷却时间仍然有效。SDK 在启动和恢复时都校验身份。只读请求和有校验的下载可以在断线后有限重试。发送过程中若管道中断，SDK 不会自动重发，请先核对目标消息。

先停止下载器，再检查待核实操作。核对完成前保留原数据库和文件。

```console
python -m tmd_grammers.reconcile sessions/user-v2.db
```

自 0.7.2 起，SDK 和引擎要求 IPC v2 支持 `publish_ticket`。请与应用一起升级，备份时同时保留最新投递日志、下载回执和加密账号目录。单独恢复某一侧的旧快照可能破坏发送记录。

绑定日志后，先注册 `journal.ticket_handler` 并执行 `await user.recover_tickets(journal)`，再扫描任务。持久任务的 `attempt.stage(db, ticket)` 将所选成员关联到本次票据并返回 `True`。收到回执或启动恢复时，`ticket_handler(db, ticket, unknown_ids)` 和回执在同一事务内结算。两个回调同步使用传入的连接，不自行提交或等待网络。临时任务返回 `False`，提交后在 `attempt.settled(unknown_ids)` 中更新内存进度。

准备、上传暂存、限流和明确拒绝不占次数。引擎在调用 Telegram 前写入即将发布的标记，回复前再保存结果。两次落盘之间崩溃，发送结果无法确定。**第一次出现未知结果就暂停该笔发送，等待人工核对**。单条消息和旧日志中的 `uncertain` 记录也遵循此规则。重启或显式传入 `retry=True` 都不能绕过核对。相册回执不全、已关联票据缺失或凭据冲突时同样需要核对。

`--confirmed` 按成员顺序登记核实过的目标消息 ID。`--verified-absent` 只修改投递日志，无法判断应用中哪条任务需要恢复。使用 TMD 3.0.3 时，请在停机后运行 `python -m module.recover_sends sessions/user-v2.db` 核对暂停和未结算的任务。恢复工具在 `Journal.recovery()` 的独占事务中同时处理日志和所选任务，不会发送消息。 核对未送达后，仅原成员和原内容可以沿用旧随机号重试。不要手动删除活动票据。

引擎提交已完成文件和回执时会保护已有目标。[Windows](https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_rename_info) 使用打开的文件句柄，Linux 使用 `renameat2(RENAME_NOREPLACE)`，macOS 使用 `renameatx_np(RENAME_EXCL)`。遇到路径越界、目标冲突或文件系统不支持独占提交时，引擎会停止操作并保留可恢复状态。

Linux 挂载不支持独占改名时，下载文件和回执可通过同目录硬链接独占创建。遇到冲突或链接数异常会停止提交。凭据存储不走此回退。

无论媒体保存在几层子目录中，新生成的 `.sha256` 和 `.owner` 回执都集中在下载根目录的 `.tdl-meta/` 下。备份下载内容时请一并保留该目录。未完成的文件和续传断点仍保存在媒体所在目录。

引擎优先读取集中存放的回执。只有对应回执不存在时才读取媒体旁的旧回执，旧回执不会自动迁移。集中回执损坏时，引擎会拒绝使用旧副本。旧版引擎无法读取集中目录。回退前请先停止程序，再按原名将对应回执放回各自的媒体目录。

上传后始终保留本地文件，包括完整确认成功的上传。旧参数 `cleanup=True` 仅在 `retained` 中返回保留的成员消息 ID。引擎拒绝旧的 `cleanup` 命令。上传前先校验文件，发布前再核对实际上传字节的长度和 SHA-256，不符时停止发布。仅当其余载荷完全一致时，已确认上传才允许换路径复用回执。请保留账本。旧记录改名后无法匹配时，应先恢复原路径。

### 论坛话题

0.7.1 新增 `UserClient.forum_topics`，可分页查询论坛群的话题编号和标题。每页设置的上限为 1–100 项。SDK 会拆分包含额外置顶话题的批次。即使某一页不足上限，也请沿用同一个客户端、群和关键词，将 `next` 原样传回，直到它为 `None`。游标过期后从第一页重新查询。

```python
page = await user.forum_topics(chat_id, query="资料", limit=25)
if page["next"] is not None:
    page = await user.forum_topics(chat_id, query="资料", limit=25, cursor=page["next"])

selected = await user.forum_topics(chat_id, ids=[1, 42])
titles = {item["id"]: item["title"] for item in selected["topics"]}
```

按编号查询时一次最多传入 100 个正整数，不能同时传关键词或游标。已删除的话题会略过，缺失标题返回空字符串。话题可同名、可改名，归档时建议用群 ID 和话题 ID 一起标识。

消息包含布尔字段 `topic_created`。话题创建事件以自身消息 ID 作为 `topic_id`。其他论坛消息返回实际话题号，General 为 `1`。非论坛消息没有默认话题。跨群引用缺少可信根消息时不推断话题。服务消息只参与定位。

`UserClient.deliver` 的 `source_topic` 限定来源，发送前会再次核对，原操作键保持不变。目标话题单独传 `topic`。发送到 General 请传 `None`。传入 `topic=1` 会触发 `invalid_topic`。旧账本中的 General 回执仍会拦截重复投递。

## 升级到 0.6.0

单文件和批量任务都使用主项目的 `chat` 范围或 `UserClient`。0.6.0 移除了 IPC v1、`legacy`、`Downloader`、`--bridge`、`--resident`、`--queue` 和直接传入链接的旧命令。底层 `--user` 入口要求 IPC v2 握手。Windows 保留离线 `--repair-alias` 命令。

## 参与开发

从源码构建时，请连同已固定版本的底层库一起克隆。

```console
git clone --recurse-submodules https://github.com/tangyoha/tmd-grammers.git
cd tmd-grammers
```

以下文档介绍实现、维护和发布流程。

- [构建、同步上游与回滚](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/maintenance.zh-CN.md) · [分仓边界](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-001-grammers-split.md)
- [IPC v2](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-002-user-ipc.md) · [下载调度](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-006-resident-ipc.md) · [论坛话题](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-007-topic-scope.md)
- [0.6.0 发布检查](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-008-release.md) · [MIT 许可证](https://github.com/tangyoha/tmd-grammers/blob/dev/LICENSE)
