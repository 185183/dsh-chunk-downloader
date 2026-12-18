# dsh-chunk-downloader

给 [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)（DSH）用的**多线程 HTTP 分段下载器**插件。

把一个大文件的下载链接按 HTTP Range 切成小分片，并发拉取、失败/太慢的片自动对半拆开重排，下完按序合并并校验；**启动即返回任务号**，下载始终在后台跑，并接入 DSH 的「后台任务」面板显示进度与停止按钮。

- 零第三方运行时依赖：传输层调用系统自带的 `curl`（Windows 10/11 自带 `curl.exe`）
- 纯本地插件：没有遥测、没有内置镜像、不探测本地网络服务；需要代理时由调用方显式传 `proxy`
- 请只下载你有权下载的内容

## 功能

- **小分片工作池**：默认每片 4 MB、16 个并发 worker（`segments` 可调 1–32，`chunk_mb` 可调 1–64）
- **慢片 / 失败片自动拆分重排**：单片低于阈值或连续失败时对半拆成更小的片交给空闲 worker，已下载的前缀保留
- **断点续传**：`.parts/manifest.json` 记录分片清单，每个分片一个 `p<起始字节>.bin`；重跑时按 part 文件大小续传剩余区间（`resume: false` 清空重下）
- **429 退避**：被限流时退避重试而不消耗拆分逻辑
- **顺序合并 + 流式 sha256**：固定内存占用合并；可传 `expected_sha256` 校验，不符则任务失败并保留分片供排查
- **始终后台**：启动工具立即返回 `job` 号；`chunk_download_status` 查进度，`chunk_download_cancel` 取消（kill 派生的 curl 子进程，已下分片保留）
- **DSH 后台任务面板**：若宿主提供 `jobs` 服务，会把任务注册为 `kind: 'chunk-download'`，每秒更新一行进度，面板里的停止按钮同样能取消；没有该服务时自动跳过
- **优雅降级**：服务器不支持 Range 时退化为单连接整文件下载

## 安装

环境：DSH `0.3.0-rc.4` 及以上（`engines.dsh: ^0.3.0-rc.4`）、Node.js ≥ 20、系统 `curl`。

- **npm（推荐）**：发布后在 DSH 插件管理（`plugin_manager` 的 `install_bundle`）按包名安装 `dsh-chunk-downloader`；或让助手安装。
- **本地试用**：clone 本仓库后，用 DSH 插件管理把本地目录装入 desktop profile（`dsh plugin --profile <name> add link:<绝对路径>`，或手动在 profile `package.json` 的 `dependencies` / `dsh.profile.bundles` 里加入）。

安装后工具自动出现在会话工具表中，无需配置。

## 工具

| 工具 | 说明 |
|---|---|
| `chunk_download` | 启动后台分段下载，立即返回 `job` 任务号 |
| `chunk_download_status` | 查询任务：状态、已下载字节、总大小、平均速度、路线、阶段；省略 `job` 列出全部任务 |
| `chunk_download_cancel` | 取消运行中的任务（kill 子进程，保留已下分片） |

### `chunk_download` 参数

| 参数 | 必填 | 说明 |
|---|---|---|
| `url` | 是 | http/https 链接（跟随 302 跳转） |
| `dest` | 是 | 落盘绝对路径（含文件名）；分片放 `<dest>.parts/` |
| `segments` | 否 | 并发 worker 数，默认 16，上限 32 |
| `chunk_mb` | 否 | 每个分片大小（MB），默认 4，范围 1–64 |
| `proxy` | 否 | 显式指定 HTTP 代理，如 `http://127.0.0.1:8080`；留空则直连（curl 自身仍会读取 `HTTPS_PROXY` 等环境变量） |
| `expected_sha256` | 否 | 合并后校验的 sha256（十六进制，不区分大小写）；不符则失败并保留分片 |
| `resume` | 否 | 默认 `true` 复用已有 part 续传；`false` 清空重下 |

调用示例（由模型/助手发起）：

```
chunk_download
  url  = https://example.com/releases/big-file.tar.gz
  dest = /path/to/downloads/big-file.tar.gz
  segments = 16
  chunk_mb = 4
  expected_sha256 = <可选>
```

### 进度与状态

- `chunk_download` 立刻返回 `job`（形如 `dl-xxxxx-xxxx`）与中文说明；不会阻塞当前对话。
- `chunk_download_status` 返回人类可读文本，如：`任务 dl-…：进行中 … 已下载 490.5 MB / 854.8 MB（57.4%）平均 2.30 MB/s`。
- 任务表在内存中，DSH 重启后丢失（但分片与 `manifest.json` 留在磁盘，重新 `chunk_download` 同 `dest` 且 `resume` 默认开启即可续传）。

## 工作原理

1. **探测**：`curl -I -L` 取 `Content-Length` 与 `Accept-Ranges: bytes`；没有 `Accept-Ranges` 时用 `Range: bytes=0-0` 发一次请求，返回 `206` 即支持分段；不支持 Range 则整文件单连接。
2. **计划分片**：按 `chunk_mb` 生成 `{s, e}` 区间列表（字节闭区间），写入 `.parts/manifest.json`。
3. **工作池**：`segments` 个 worker 从待办队列取分片；每个分片调用 `curl -r s-e` 追加写入 `p<s>.bin`（流式落盘）：
   - 45 秒无数据 → 视为挂起，kill 该 curl；
   - 20 秒窗口内速度低于 32 KB/s → 判为慢片，kill 并对半拆开重排；
   - 连续两轮无进展或失败两次 → 拆片（每半仍大于 512 KB 时）；429 则退避重试；
   - curl 带 `-f`，4xx/5xx 的错误页不会被写入分片。
4. **合并**：校验分片首尾连续覆盖整个文件后，按序流式拼接到 `dest` 同时计算 sha256（8 MB 缓冲）。
5. **收尾**：校验通过（或未提供期望值）后删除 `.parts/`；校验失败保留分片与 manifest。

所有网络传输由系统 `curl` 完成；插件负责调度、重试/拆分、落盘、合并、校验与 DSH 工具/任务面板适配。

### 环境变量

| 变量 | 说明 |
|---|---|
| `DSH_CHUNK_DOWNLOADER_CURL` | 覆盖 curl 可执行文件路径。默认 Windows 用 `curl.exe`，其他平台用 `curl` |

## 隐私与安全

- 插件不发起任何网络请求本身，全部下载由系统 `curl` 按你给的 URL 执行；没有遥测、统计或回传。
- 不内置任何第三方镜像站，不主动探测本地网络服务；代理只能由参数显式指定，或由 curl 按自己的环境变量规则使用。
- `dest` 是调用方给出的路径：请只让你信任的会话/模型使用本工具，避免写入意外位置；插件会创建 `dest` 的父目录。
- 下载的内容可能受版权/许可保护：**请只下载你有权下载的内容**；本工具不提供绕过付费墙、DRM 或访问控制的能力。

## 已知限制

- 仅 HTTP(S)；FTP、磁力、BT 等不在范围内。
- 需要服务器返回 `Content-Length`；分块传输（无长度）或 HEAD 被拒且无长度的站点不支持。
- 分片并发受服务器 Range 实现与限流策略影响；某些 CDN 不支持多区间并发，会自动退化或报错。
- 不支持限速、断点任务跨重启自动恢复（需重新调用 `chunk_download` 同 `dest` 触发续传）。
- 未对不同 CDN 做完整兼容矩阵测试；网络传输错误信息来自 curl，为英文原文。
- 未在 Linux/macOS 实机测试（代码按平台选择 `curl` 与 `/dev/null`，理论可用）。

## 目录结构

```
index.js            插件主体：curl 调用、分片调度、合并校验、三个工具与后台任务面板集成
cordis.patch.yml    DSH bundle 补丁（id: chunk-downloader）
locale/zh.json / en.json  插件管理器的标题与描述
icon.svg            自绘图标
README.md · LICENSE (MIT) · .github/FUNDING.yml
test/               node:test 自动化测试（本地 HTTP Range 服务器端到端）
```

## 测试

```bash
node --test
```

测试不访问外网：在 `127.0.0.1` 起一个支持 `HEAD` / `Range` 的本地 HTTP 服务器，通过模拟 DSH 上下文注册并调用工具，覆盖：
- 分片规划、路径、manifest 读写等内部函数；
- `chunk_download` 立即返回任务号 → 并发下载 → `chunk_download_status` 轮询到完成 → 文件内容/sha256 与期望一致，且 `.parts` 清理；
- `expected_sha256` 不符时任务失败并保留分片；
- `chunk_download_cancel` 取消不存在的任务、以及错误链接（探测失败）的失败状态；
- DSH 后台任务面板注册（假 `jobs` 服务）：`kind: 'chunk-download'` 与进度回调。

## 许可

[MIT](./LICENSE) © 2026 wmcyywq

<a id="sponsor"></a>

## ☕ 支持作者 / Sponsor

`dsh-chunk-downloader` 是业余时间维护的开源项目。如果它帮到了你、让你想请作者喝杯奶茶，欢迎**随意打赏**——这只是纯粹的心意支持，不附带额外权益、付费功能或更新承诺；插件本身依然完全开源、免费使用。

- **爱发电**：[afdian.com/a/wmcyywq](https://afdian.com/a/wmcyywq)（5 元/月 或自选金额）
- **微信赞赏码**（扫码随意打赏）：[赞赏码图片](https://github.com/185183/dsh-neural-mind/blob/main/assets/sponsor/wechat-praise.png)

谢谢每一份心意 ♡
