# tmd-grammers 0.6.0 维护与回滚

## 构建边界

`tmd-grammers` 维护 IPC、用户账号、下载和 SDK。`grammers-tmd` 维护与上游的差异。两仓按同一所有者下的同级路径部署，`third_party/grammers` 是受版本控制的 gitlink。用有权读取该提交的 Git 客户端克隆，随后运行 `git submodule update --init --recursive`。当前 pin 是 `3854d9891edc7ccc5a3770063d28fed93c0f232d`，Telegram Layer 233。CI 不向外部 PR 提供私有仓库令牌。公开 CI 需要可读的底层仓库及其提交。

## 公开仓库的补丁来源

公开子模块从 Codeberg 基线的干净快照开始。最初的 15 个下游提交使用 Downstream-source 记录对应的开发提交，登录文档使用无效占位符。历史验证报告中的开发提交仅供溯源，当前以 gitlink 和公开提交为准。同步上游时，在独立目录比较上次基线和新的上游版本，复查补丁后将变更应用到公开分支的后继提交，保留占位符和两份上游许可。

## 验证候选

使用干净检出、CPython 3.12、Rust 1.96.0、rustfmt、Clippy 及系统链接工具链。Windows 选 MSVC x64，macOS 使用原生架构和 Apple 命令行工具，Linux 需要 binutils。`uv` 负责隔离安装每个受测的 Python。运行这些命令不会登录 Telegram。

```console
python -m pip install -r ci/build-requirements.txt
python tools/ci.py fork
python tools/ci.py rust
python tools/ci.py build
python tools/ci.py installed
```

- `fork` 验证底层协议与 sender 的本地测试和文档测试，分普通、代理两种配置。不要执行联网的上游集成用例。
- `rust` 验证格式、Clippy、引擎和独立下载库。执行耗时测试时使用 `cargo test --locked --manifest-path crates/desktop-download/Cargo.toml -- --ignored`，运行前检查当前版本被忽略的用例仍为本地测试。
- `build` 校验子模块清洁度、固定 Git 引用、8 个本地 crate、协议层和版本。Linux 以 Zig 指向 glibc 2.28，使用 auditwheel 和 readelf 阻断不兼容的动态依赖。macOS 通过 otool 核对最低版本与库路径。Windows 检查 PE 架构。所有平台逐项核对 wheel 文件、二进制与 Cargo 输出、元数据、许可和 RECORD。
- `installed` 在各 Python 版本中执行已安装 SDK、真实离线子进程及账本测试。默认覆盖 3.11 至 3.15。只指定 `--versions 3.12` 可以快速定位，不能代替完整矩阵。
- 五个原生任务交付的 wheel 单独放到空目录，再执行 `python tools/ci.py assemble --out 目录`，生成对应的原生程序压缩包和 SHA256SUMS。汇总拒绝混入其他文件、缺少平台或不匹配版本。严禁将交叉编译检查当作原生验收。
- 将验证过的 wheel 放入主项目的 `wheelhouse`，运行 `python ci/verify.py test --wheelhouse wheelhouse`。两个仓库的版本需同步，见 [SPEC-008](SPEC-008-release.md)。

## 发布隔离

分支推送、PR 和手动 CI 只验证构建。发布由管理员推送新的受保护版本标签触发。只有准备正式发行时才推送标签，推送之后没有人工审批步骤。每次只推一个标签。

- 确认 `dev` 上的目标提交已通过五个平台的 CI，`Cargo.toml` 和 `pyproject.toml` 版本一致。标签必须为 `v主版本.次版本.补丁`，例如 `v0.6.0`。按标签重新编译并核对所有安装包。标签所指提交必须在 `dev` 历史内。
- `tangyoha/tmd-grammers` 使用 `publish.yml` 和 `pypi` 环境作为 PyPI Trusted Publisher。`release` 环境负责 GitHub Release。两套环境只允许 `v*` 标签部署。一个规则集限定管理员创建版本标签，另一个禁止修改和删除，后者不允许管理员例外。
- 如果发布失败，先核对 PyPI 上的实际版本、每个文件的 SHA-256 和 GitHub 资产。只重跑失败的任务。不要替换版本标签或混用不同构建的同名 wheel。已有部分上传时先核查差异，必要时修订版本重新发行。
- 首次启用时先确认 PyPI 的待发布者绑定正确。引擎发行成功后，主程序才能用固定版本从 PyPI 验证正式安装路径。

## 同步官方 Grammers

1. 从 [官方 Codeberg 仓库](https://codeberg.org/Lonami/grammers) 拉取已审核的目标提交。底层仓库用 `git fetch --no-tags upstream master`，再用 `git log --oneline e61cf85..upstream/master`、`git diff e61cf85 upstream/master -- grammers-tl-types/tl/api.tl` 检查变动。新克隆缺少 `upstream` 时，先用 `git remote add upstream https://codeberg.org/Lonami/grammers.git` 注册。
2. 在独立干净副本基于目标 SHA 新建 `codex/` 候选分支。按 `TMD_PATCHES.md` 分组重放仍需保留的提交。逐项检查已由上游实现的行为，保留本地测试及许可。只对实际需要变更的依赖更新锁文件。
3. 在底层仓库完成默认、代理、文档、静默连接和 Clippy 验证。业务候选分支显式取回新底层提交，在子模块中 `git switch --detach` 到该 SHA。审查 TL 变更后按需更新 `tools/check_grammers.py` 的 `LAYER`。将子模块指针和经审核的配套变更一起提交，构建时要求 HEAD、暂存区和实际子模块三者一致。
4. 重做业务回归、标准 wheel 构建、安装和主项目回归。正式版本需要独立的版本号和校验值。若涉及 Telegram 线上行为，需另做授权、限流和断线恢复验收，离线通过仅证明已覆盖的本地路径。
5. 先共享底层提交，再共享业务提交。固定发布标签，用新分支承接下一次升级。升级不强推、不改写已发布历史。

## 从候选回滚

停止新任务，确认 Python 和 Rust 都已退出并释放 `client.lock` 与 `user-v2.db.lock`。执行 `python -m tmd_grammers.reconcile sessions/user-v2.db` 检查未决外发，先人工核对不确定的回执。保留原账号、账本、所有进度和下载检查点。

0.6.0 之前的 Windows 基线是主项目 `5c8551c`、引擎 `c8ebaf8` 及已验的 0.5.0 wheel。在独立环境中恢复这一组文件和旧配置，用同一 Windows 用户启动一个实例，完成只读检查后再恢复任务。Linux 和 macOS 的新授权不能搬回 Windows。不要倒退已确认外发的账本，禁止通过删除状态解决冲突。
