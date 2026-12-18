# SPEC-008 · 0.6.0 跨平台引擎与 3.0.0 主程序发布候选

> 本文保留最初的发布设计。发布触发、标签权限与环境审批规则已由 [维护手册](maintenance.zh-CN.md#发布隔离) 更新。

2026-12-17 · 实施前评审。基线为 tmd-grammers c8ebaf8，grammers-tmd 0230955，telegram_media_downloader 5c8551c。独立分支保留 0.5.0 和旧 Bot，旧配置、授权和下载目录原地不动。

## 目标与边界

1. 用户账号仅由常驻 Rust IPC v2 进程持有。Python 继续实现 Bot 身份、配置、过滤、命名、重试与游标、监听轮询、发送账本、Web 和网盘。保留命令与配置下载、论坛作用域、受保护内容限制、未决发送互斥。Bot 可独立下载收件附件，用户侧不回退 Pyrogram。保留 128 KiB desktop-download 的 priority 和 single 以及断点兼容，不优化传输，不新增实时订阅或持续追新。
2. 清除主项目 Pyrogram 用户初始化、旧协议调用和重复的用户传输、上传、转发路径；保留 Bot 所需 Pyrogram、消息适配和 SDK 公用协议代码。移除 --bridge 和 IPC v1、可选 legacy 调度及仅被它依赖的程序和基准。先检查调用者。用户可见 CLI 命令如依赖旧引擎，迁移到新引擎或明确退役并给等效入口。保留必要的旧断点格式解码和 Windows 离线修复。删除失效测试的同时增加后继行为和拒绝回退的测试。独立底层库由固定 gitlink + lock + 协议层校验管理。
3. 缺少后端的配置默认选择 rust_ipc，保留无歧义的字段和进度。显式旧后端、旧调度、冲突选项、有歧义的授权或收发身份必须在登录和存档前报出迁移办法。禁止自动复用旧 Pyrogram 用户会话、静默切换代理、切换账号或以另一身份外发。旧 Windows Rust 授权、peer pin 与 user-v2.db 可原样复用；新平台首次授权在终端独立完成。现有仅本人下载的启动器保留权限和隔离。
4. 本次不发 Telegram 消息，不动运行中的服务。测试全用离线替身、隔离目录和临时密钥，禁止读取生产凭证、启动真实 Telegram 会话、把个人配置或下载加入上下文。远端验证须得到单独许可，正式发布另行确认。

## 跨平台设计

- Windows x86_64 MSVC 原样保留 DPAPI、路径句柄和 NTFS 发布语义。Linux x86_64/aarch64 使用 glibc manylinux，macOS x86_64/arm64 使用对应 deployment target。Rust 入口和 SDK 按系统定位程序，构建钩子从目标三元组及平台校验可执行文件、位数、tag、权限、版本、内容白名单、许可证和校验和。只分发平台 wheel，每个平台一个 py3-none wheel。Linux 通过 manylinux 环境和 auditwheel 核验，禁止只改文件名宣称兼容。运行 cargo --locked，构建和测试由干净 checkout 复现。
- Unix 在单独私有用户目录中加密保存账号和各 DC 缓存，采用成熟 AEAD、版本前缀、随机 nonce 和 32 字节密钥。支持独立外部密钥文件，默认本机私有密钥仅允许本人访问，禁止覆盖已有密钥和在丢失或损坏时静默重建授权。保护私有路径、拒绝错误属主、软链接和宽权限。明确同卷保存本机密钥的安全边界。临时写盘需受限权限、同步、原子提交。会话目录单写者互斥，防止启动两个账号主连接，Python 账本锁继续独立有效。
- Unix 适配 IPC 输出路径、上传确认、下载断点、哈希校验、发布和清理。拒绝越界、软链接、重叠 profile、非普通文件、错误硬链接、替换竞争；保持已打开文件身份，支持独占创建、不覆盖发布、失败可恢复和回执核验。Unix 无法阻止有权限的同一用户恶意并发改名，输出目录只授予受信任写入者；涉及已打开目录的操作优先用目录描述符锚定。目标存在或不支持原子不覆盖操作时安全失败。验证跨平台 Unicode、空格、嵌套路径、取消、重启、损坏和重复任务。
- 默认不改变已有本地代理策略。Linux 容器需有可达的代理方案，明确同网络命名空间或显式配置的入口。敏感配置只在运行时挂载，代理不可达直接报错。容器重建后保留授权、密钥、进度和下载卷。Windows 密文不能搬到其他平台直接使用。

## 构建验证和发布隔离

- 基础库可从同级远端递归检出，独立运行必要的 Cargo 回归。引擎维护 Rust 和 Python 元数据 0.6.0，主程序 3.0.0 固定引擎版本和 IPC 握手，安装入口、示例、文档与 CI 同步。支持 CPython 3.11–3.15，按平台安装测试，记录每个实际矩阵结果。运行 Rust 单测、独立下载库、SDK、主程序回归与代码检查，明确区分长时手动压力项和平台测试。禁止跳过失败来满足门槛。
- Rust CI 在 PR、分支或手动触发时构建五个 wheel 和各自的原生程序，安装后运行 SDK、IPC 子进程和离线回归，汇总哈希与发布资产。主程序可使用同次验证的本地 wheelhouse 或已正式发布的固定依赖，保证未发布候选也能端到端联调，移除不稳定依赖引用。Windows PyInstaller 必须实际打入 SDK、二进制及模板，离线启动验证。
- 主仓库 Docker 选择 Debian slim，安装固定依赖、匹配架构的 wheel 和 rclone，保留 Compose 工作目录及运行时卷。限制构建上下文。PR 仅构建，版本构建复用同一 Dockerfile。Buildx 构建 linux/amd64、linux/arm64，加载镜像逐架构运行程序与 Rust 握手、模拟检查凭证重用、配置、卷权限、拒绝明文或错误密钥和越界路径。区分原生和仿真结果。不可只验证镜像标签或 SDK import。
- CI 运行默认只读、无发布凭证、不接触 Telegram。提交、PR 和预检不推送镜像、不创建 Release、不发 PyPI、不打标签。显式人工发布需要受保护的 environment、正确仓库与版本、审核的提交和完整测试通过。引擎按标签与元数据一致后使用 PyPI Trusted Publishing 和 GitHub Release；随后主项目从正式发行物验证，再发布 GitHub Release 与 Docker Hub 多架构清单。认证只在发布 job 使用，禁止长时令牌进入源码和镜像层。
- 分支和预检可撤回。回滚使用两仓基线 Git 提交、原 wheel 和原授权，核对未决发送账本，避免同一会话双开。正式发布前提供 AGY SPEC 与代码审核记录、实跑任务和日志、产物哈希、已知限制、迁移步骤及待授权事项。没有实测的平台不得标为通过。

## 首轮审查后的实施约束

以下细则优先，覆盖 AGY 提出的 5 项。

1. Linux Compose 采用 `network_mode: host`，移除端口映射，启用已配置的宿主机回环 SOCKS5 或混合代理。隔离桥接网络部署需要 `network_mode: service:proxy` 的同命名空间代理或本地受控转发。Docker Desktop 需显式支持 host 网络或部署同命名空间代理。说明 Web 暴露范围，默认不打开管理端口。不接受任意远端代理地址、鉴权参数和隐式直连。拒绝缺失或不可达代理，离线测试只用本地测试端口。
2. Unix `TMD_PROFILE_DIR` 缺省 `$HOME/.telegram_media_downloader/default`，容器为 `/state/profile`，`TMD_KEY_FILE` 缺省私有目录下的本地文件，容器为 `/keys/profile.key`。Compose 分卷持久化 /state、/keys 和 /app/sessions，/app/downloads 与配置、进度文件单独挂载。Unix 密钥为应用管理的 0600 文件，父目录私有，不假定只读挂载可以初始化。密钥不进入镜像或 argv。明确 profile 与密钥必须成对保管，一个 profile 只准一个主连接。Rust client.lock 锁整个 profile，Python user-v2.db.lock 锁业务账本。不同电脑、复制 profile 或独立授权不可全局互斥，禁止复制。若发现旧 media_downloader.session 及相关 SQLite 辅助文件，拒绝启动，提示先停旧程序并单独备份移开，不读取其内容。合法的 *_bot.session 不受此规则影响，继续单独验证。
3. Docker 构建采用默认拒绝、白名单允许的上下文，不纳入实际 config.yaml、data.yaml、sessions、*.session*、*.key、*.dpapi、.env、*.db、下载、日志、Git 和环境目录。PyInstaller 仅打包必要资源、SDK、Rust 程序和单独的脱敏模板。发布流程只允许手工 dispatch 已存在、受保护且与版本和源码匹配的标签，受控 environment 并复核仓库身份，普通分支、PR、试验仓库无发布动作。私有试跑只上传脱敏的受控源码快照，移除外层 Git 历史；同级源码可在一次性 checkout 内初始化本地 Git 基线和子模块引用，记录原始 pin 和 tree 对照证明，正式仓库保持固定子模块校验。受限跨仓依赖需显式只读授权，不向 PR 注入密钥。候选 wheel 从构建 artifact 传递，正式版固定精确版本。
4. Unix 目标提交采用 Linux renameat2(RENAME_NOREPLACE) 和 macOS renameatx_np(RENAME_EXCL) 或等价独占原语。文件系统不支持时报告失败保留可恢复现场，禁止 exists + rename 和覆盖式降级。验证 overlayfs、卷内已存在目标、失败保留检查点、同账号锁、错误密钥。固定 Pyrogram 补丁提交，升级或移除过时依赖，逐版本运行 CPython 3.11–3.15 安装与离线测试，不能以收窄矩阵规避。
5. 明确移除 download_engine、telegram_backend: pyrogram 和 telegram_schedule: legacy，报错指向 rust_ipc、priority 与迁移文档。保留 --user、首次登录、Windows --repair-alias，取消仅用于实验的单链、--bridge、--resident、--queue 旧调度入口，对应迁移到主程序单链接/配置批量或 SDK UserClient。继续验证现有断点 128/256/512 KiB、原回执键、相册与账号绑定，user-v2.db 不做破坏性迁移。回滚必须先停新实例，确认两把锁已释放，检查 user-v2.db 未决项，保留原授权与账本，恢复 5c8551c+c8ebaf8 及 0.5.0 已验 wheel 与配套旧配置，完成只读心跳后再恢复任务。
