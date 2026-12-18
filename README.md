# tmd-grammers

`tmd-grammers 0.6.0` 是 Telegram 用户账号引擎，搭配主程序 3.0.0 使用。它把 Rust 程序和异步 Python SDK 装入同一个 wheel。下载器用一对匿名标准管道连接一个常驻子进程，无需监听端口。Rust 通过固定版本的 Grammers 处理用户授权、历史、相册、讨论、权限、文件传输与用户发送。Python 保留 Bot、过滤、队列、Web 及本地业务状态。

## 安装和首次使用

支持 CPython 3.11 至 3.15。目标平台为 Windows x64、Linux x86_64 和 arm64（glibc 2.28 以上）、macOS Intel 和 Apple Silicon（系统版本至少 11，另需满足 Python 自身的系统要求）。不提供通用源码包。每个 wheel 都含原生程序，无需在用户机器上安装 Rust。

从已审核的候选构建下载 wheel 和 SHA256SUMS，核对哈希后放到 `wheelhouse/`。在下载器的虚拟环境中执行以下命令。

```console
python -m pip install --only-binary=:all: --no-index --find-links=wheelhouse tmd-grammers==0.6.0
python -c "from importlib.metadata import version; print(version('tmd-grammers'))"
```

确认 0.6.0 已发布后，才可以省略 `--no-index --find-links=wheelhouse`。独立的 `tdl-rust-*.zip` 主要供自行实现 IPC 的集成方使用。普通用户只需 wheel。

使用支持 v2 的下载器，配置 `telegram_backend: rust_ipc`，去掉旧的 `download_engine`。显式配置本机 SOCKS5 或混合端口。新账号从交互式终端启动下载器即可，也可以单独运行首登命令。`--config` 需要 `ruamel.yaml`，读取 API ID、API Hash 和可选账号 ID。省略时从终端输入。

```powershell
python -m tmd_grammers.login --proxy-port 7897 --config .\config.yaml
```

Windows 已有 `%USERPROFILE%\.telegram_media_downloader\default\grammers.dpapi` 时直接启动下载器。首登命令拒绝覆盖已有凭证。每个配置目录只允许一个用户主连接。初次绑定后保留 `sessions/user-v2.db`，它记录账号、应用绑定、发送回执及监听进度。不要复制用户授权给 Pyrogram。Bot 使用自己的独立身份。

Linux 和 macOS 默认在 `$HOME/.telegram_media_downloader/default` 使用 `grammers.vault` 和 `profile.key`。可用绝对路径 `TMD_PROFILE_DIR`、`TMD_KEY_FILE` 分开存放。要求所有者私有目录和文件（0700 和 0600）。备份时同时保留密文与对应密钥，分开保管。发现已有凭证但缺密钥时拒绝启动，请恢复原密钥。Windows 使用当前用户的 DPAPI。跨系统或更换 Windows 用户请独立登录，禁止转换或复制授权后并发登录。首次登录及 Bot 模式须显式传入本地 SOCKS5 或混合端口。Linux 与 macOS 请一直保留代理配置。

## 调度与持续下载

`UserClient(root, schedule="priority")` 使用同一个 IPC v2 worker。每个媒体数据中心默认最多 8 条连接，缺少媒体路由时普通连接上限为 1，使用最多 4 个文件槽，优先给同一 DC 队首可执行的文件派发分片。没有可派发的分片时，下一文件可接手空闲连接。不同 DC 共享账号级限流。可用 `connections=2` 等参数降低单 DC 上限。

- `single` 只允许一个自适应下载。它和默认的 `priority` 共用 [Desktop 下载核心](docs/SPEC-006-resident-ipc.md)，每个进程只选定一种模式。网络片固定为 128 KiB，写盘兼容 128、256、512 KiB 断点。每条连接从 4 片开始，最多 16 片。全账号最多 128 片在途。空闲 15 秒回收下载连接，保留有效授权、会话数量并重置窗口。
- 0.6.0 移除了 `legacy`、IPC v1、`Downloader`、`--bridge`、`--resident`、`--queue` 和旧的直接链接命令。单文件与批量任务均使用主项目的 `chat` 范围或 `UserClient`。交互式登录使用上面的 SDK 命令。原始 `--user` 入口需要 IPC v2 握手，不接受交互式 URL。Windows 保留离线 `--repair-alias`。
- `await user.status(restart=False)` 只查询现有进程，返回当前下载数、连接数、窗口和进程累计诊断。在 Desktop 模式，`rps` 统计最近一秒文件请求数。`part_retries` 为分片重试，`session_replays` 为协议补发。`flood_waits` 为账号累计等待次数，`cooldown_ms` 表示剩余冷却。进程重启会重置诊断，持久冷却仍然有效。

Windows 数据和回执使用打开的文件句柄发布。Linux 使用 `renameat2(RENAME_NOREPLACE)`，macOS 使用 `renameatx_np(RENAME_EXCL)`。目标冲突、越界、文件系统不支持独占提交时停止，保留可恢复状态。详见 [常驻接入与回滚](docs/SPEC-006-resident-ipc.md)和 [FileRenameInfo](https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_rename_info)。

## 调用与故障恢复

```python
from tmd_grammers import UserClient

async def inspect_public_channel():
    async with UserClient("downloads", proxy="socks5://127.0.0.1:7897") as user:
        channel = await user.resolve_chat("telegram")
        async for message in user.history(channel["id"], cursor=459, end=459):
            print(message["id"])
```

每次启动及故障恢复均验证身份。只读请求和有校验的下载可以在连接中断后有限恢复，发送不会因管道丢失自动重放。轮询、IPC 进度及暂停不会创建额外用户授权。程序停止后可运行 `python -m tmd_grammers.reconcile .\sessions\user-v2.db` 检查待核实操作。核对目标消息前保留原数据库与文件。

## 论坛话题

0.6.0 的消息包含布尔字段 `topic_created`。论坛中，创建事件的 `topic_id` 为事件自身 ID，普通消息按实际归属返回话题号，General 为 1。非论坛不会被补上 1。缺少可信根的跨群引用不推断话题。服务消息只参与定位。

调用 `UserClient.deliver` 时可以用 `source_topic` 限定来源。它会在发布前再次核对，不改变原操作键。目标话题另用 `topic`，General 统一传 `None`，不得用 1 伪造回复。旧账本已有的 General 记录仍会拦截重复投递。请搭配同版主程序使用。详见[话题范围规范](docs/SPEC-007-topic-scope.md)。

## 维护与回滚

- [IPC v2 规范](docs/SPEC-002-user-ipc.md)记录身份、范围、发送和验收契约。0.6.0 的接口变化以 [SPEC-008](docs/SPEC-008-release.md) 为准。
- [分仓规范](docs/SPEC-001-grammers-split.md)记录底层与业务边界。`third_party/grammers` 固定 Grammers 0.12.0、Telegram Layer 233。
- [维护手册](docs/maintenance.zh-CN.md)给出从 Git 子模块构建、同步 Codeberg 上游、离线验证及回退步骤。先核实业务账本再回退。
