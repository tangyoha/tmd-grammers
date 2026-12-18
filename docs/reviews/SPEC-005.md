# SPEC 005 审核记录

2026-12-17 · [规范](../SPEC-005-desktop-download.md) · [上游 7.5.3](https://github.com/telegramdesktop/tdesktop/tree/2ace1e894515be4cf8c9e9c69347346404effe42/Telegram/SourceFiles)

AGY 通过 Antigravity 的只读模式独立查阅固定提交上的源文件。先查阅上游，再审核初稿 `eb8225d` 和修订稿 `6089d62`。审核材料只包含规范与本节所列的源码，未送审账号、配置、会话或测量目录。源文件来自本地干净检出，逐文件比较 SHA-256。复审补充了跨组行号摘录。

| 组别 | 直接提供的官方文件 | 初稿需要修订的内容 |
|---|---|---|
| 调度与文件 | storage/{download_manager_mtproto.cpp, download_manager_mtproto.h, file_download_mtproto.cpp, file_download.cpp}、mtproto/facade.h，复审增加 mtproto/mtproto_dc_options.cpp | 200 ms 定时器可重启，旧块聚合占用，IV 末四字节覆盖，CDN 换代、回收及计时窗口 |
| TCP 与会话 | mtproto/{session_private.cpp, session_private.h, connection_abstract.cpp, connection_tcp.cpp} | 重发换号条件、校时与已收 ID、状态查询、短包、密钥绑定期间的特殊处理 |
| 授权与路由 | mtproto/{mtproto_dc_options.cpp, mtp_instance.cpp}、mtproto/details/{mtproto_dcenter.cpp, mtproto_dc_key_creator.cpp, mtproto_dc_key_binder.cpp, mtproto_bound_key_creator.cpp} | MTProto 1.0 绑定内层、非主 DC 冷启动、路由过滤、跨 DC 转移与授权隔离 |

首次上游调研还包括 storage/file_download_mtproto.h、mtproto/session.cpp 与 mtproto/mtproto_response.cpp。复核时明确了以下边界。

* 绑定失败不会触发自动删除用户已有永久授权。普通和 CDN 路由均排除媒体专用地址，CDN 只使用该 DC 的可信公钥，不回退到主网密钥。无可用媒体专用地址时，宿主主连接上限为一。
* 源 DC 负责调度。CDN 连接故障按源 DC 和连接代次去重。非尾片必须足长，换代后清空旧哈希，校验成功才允许写入。大于原窗口的迁移请求不参与正反馈。
* 截图只是整机参考。三轮冷进程均用相同的 worker SHA-256、相同文件和应用代理。首个正数进度之后取连续 20 秒的唯一有效字节增量。文件未下完不报告完整文件摘要或完整性结论。
* 17 强校时回退同时更新 ID 生成器下界。换会话时更新所有批次，绑定单独计时。32/33 先重置会话再绑定。

## 审核结果

三组复审均同意进入编码，无未解决的 P0。授权组要求补明异常授权和路由隔离的两条 P1 前提，已写入 A2、S1。调度组和会话组的实现建议已写入 D5、实网口径、S6 和 A1。通过范围限于设计。实际代码、测试与部署须单独复核。

| 核对组 | 初稿 | 复审 |
|---|---|---|
| 调度与文件 | 待修改 | 同意，明确同源超时只记一次 |
| TCP 与会话 | 待修改 | 同意，补充换号与独立绑定计时测试 |
| 授权与路由 | 待修改 | 有条件同意，已补全 401、绑定无效及路由过滤条件 |
