# DataDeck 开发与交接

DataDeck 是默认个人模式（`admin` 登录）、可启用团队鉴权的本地数据库工作台，支持回环 HTTP 或绑定指定 IPv4 的 HTTPS。功能和限制见 [README](README.md)，部署与回滚见 [deploy/README.md](deploy/README.md)。本文件面向所有参与开发的维护者和智能体。共享进度以 GitHub 上可见的分支、提交、PR 和测试结果为准。

## 开始工作

先确认目标分支和未提交修改，了解最近的变更。不要清理、重置或改写其他人的工作。

```sh
git status -sb
git remote -v
git fetch origin --prune
git log --graph --oneline --decorate --all -25
```

- 从 `origin/main` 建立按任务命名的独立分支，例如 `codex/live-latency`。不同智能体并行工作时使用独立 clone 或 worktree。可用 `git worktree add -b codex/live-latency ../datadeck-live-latency origin/main`。
- 接续已有任务时先查看该任务的远端分支、提交和 PR。不要从落后的本地 main 重新实现相同功能。修改共享入口、接口或存储格式前先确认重叠的改动。
- 按功能、修复、测试或文档拆分有意义的提交，提交说明使用 `feat(sync): ...`、`fix(backup): ...` 等可检索前缀。提交前用 `git diff --cached --check` 和 `git diff --cached --stat` 检查选中的文件。使用明确的文件路径暂存。
- 获授权后用 `git push -u origin HEAD` 共享任务分支并提交 PR，写清目标、行为变化、验证、未验证项、兼容性和回滚。需要保留各次提交时采用合并提交。不要对共享分支强推。交接时附分支、提交号、PR 和遗留事项。

## 目录与接口

- 根目录为一个 Go main 包。入口、HTTP 防护和路由见 `main.go`，数据源、工作台和导出见 `sources.go`、`execute.go`、`redis.go`、`export.go`。
- `sync_*.go` 负责计划、调度、进度、重试和通知，`ddl_*.go`、`compare_*.go`、`schema_diff.go` 处理结构、比对和修复。
- `backup_*.go` 处理逻辑归档、恢复与对象存储，`inspection*.go` 是巡检，`live*.go` 是按需实时监控。`alert_*.go` 是后台数据库告警，复用实时监控的汇总采样和 `sync_alert.go` 的钉钉限流。告警仅在资产显式开启恢复、资产 ID 和连接指纹均匹配时自动恢复。
- `performance*.go` 负责可选历史采样、SQLite 存储、区间统计、事务与执行计划，页面入口在 `web/src/LivePage.tsx` 和工作台。采样模式与告警、实时概览共用引擎适配层，修改后运行 `make performance-smoke live-smoke alerts-smoke live-postgres-smoke integration`。
- `automation*.go` 管理周期只读检查、加密任务及调度，`replication.go` 供检查和巡检共用，`inspection_daily.go` 负责评分与日报。预约写入只通过 `change_schedule.go` 分派已审批的单次工单。修改后运行 `make automation-smoke inspection-smoke changes-smoke compare-smoke integration`，通知测试必须使用模拟回执。
- `change_sql.go` 负责工单语法、风险评估、参数化 DML 和事务校验，`change_direct.go` 单独校验 ClickHouse 与 Doris 直写工单的命中数据和回读结果，`change_service.go` 负责状态、审批、审计和回滚，页面入口为 `web/src/Changes.tsx`。工作台禁止直接执行 SQL 写入。变更后运行 `make changes-smoke profiles-smoke backup-smoke integration`。
- `team.go` 与 `team_http.go` 负责账号、会话、个人/团队模式、数据源授权与审计，入口为 `web/src/Team.tsx`。接口须经统一鉴权，成员接口须在服务端检查资产指纹，前端请求用 `api` 或 `apiFetch`。首次启动必须提供 `DATADECK_ADMIN_PASSWORD` 引导 `admin`；个人模式只允许 `admin` 登录、关闭成员接口，工单复核改为重新校验当前密码或审批口令。变更后运行 `make test team-smoke changes-smoke profiles-smoke smoke integration`，同时回归个人模式。
- `access.go` 决定监听地址、HTTPS 和请求来源校验：默认回环 HTTP；设置 `DATADECK_BIND_IP`（具体 IPv4）后强制 HTTPS、校验 Host/Origin/TLS，并加载 `DATADECK_TLS_FILE` 或自动生成 `<sync-state>.https-<IP>.pem`（0600，到期或 IP 不符拒绝启动）。`-healthcheck` 必须携带与服务工作模式匹配的 `-sync-state`、`-port` 和环境变量；容器内加 `-container-network`。修改后运行 `make test smoke`，并同步 README、部署说明和健康检查命令。
- `profiles.go` 管理已保存连接及启动重连，`profile_*.go` 处理加密存储、HTTP 和清单导入。资产入口在 `web/src/Sources.tsx`，与临时连接共用 `Dialogs.tsx`。修改后运行 `make profiles-smoke`。
- `web/src/engineCapabilities.json` 是 Go 和 TypeScript 共用的引擎名称和能力清单。注册连接、监控与告警分别见 `engine_connection.go`、`engine_monitoring.go`、`alert_catalog.go`。新增引擎时同步检查 `engine_capabilities_test.go` 以及成员权限，运行 `make test build engines-smoke adapters-integration`。Docker 的 Go 阶段需要复制这份 JSON。
- `web/src/main.tsx` 管理导航、连接和工作台状态，`model.ts` 是通用类型及 API 客户端。`web/src/capabilities.ts` 根据共享清单和连接属性筛选可用任务及目标。功能页按名称与后端对应。`web/src/commands.json` 同时被前端和 Go 测试读取。
- `web/static/logo.svg` 是源码。Vite 输出到 `web/static/app/` 后由 Go 内嵌，修改前端后必须重建二进制。浏览器回归在 `web/tests/`。
- 镜像依赖 Dockerfile 和 .dockerignore 的输入白名单。新增源码目录或构建输入时同步更新，并在干净检出上验证。
- `deploy/statebackup/` 是单独构建的 systemd 离线备份工具。修改状态目录、SQLite 表、密钥封装或归档清单时同步检查 `deploy/statebackup/checks.go` 及 `deploy/STATE_BACKUP.md`，在隔离目录运行 `go test -race ./deploy/statebackup`。测试使用模拟服务控制器，不应启动实际备份单元。

## 测试与变更

- 需要 Go 1.26+、CGO 编译器、Node.js 22 和 npm。运行 `make test build` 检查 TypeScript、构建、Go 竞态测试与 vet。只改 Go 时用 gofmt 格式化涉及的文件。前端使用仓库锁定的 Prettier。
- 依赖源可通过 `GOPROXY` 和 `NPM_REGISTRY` 覆盖。依赖有变动时一起提交 go.mod、go.sum 或 web/package-lock.json。不要提交 node_modules、二进制、归档、运行状态、导出数据和截图。
- 按改动挑选对应的 smoke 目标，见 [验证与扩展](README.md#验证与扩展)。浏览器测试均使用临时实例和随机引导密码（`web/tests/admin.mjs`），通过普通登录页或登录接口认证，不依赖预先启动的服务。跨库逻辑运行 `make integration`，仅在本机 Docker 的临时容器中制造测试数据。新增中间件的本地隔离验证运行 `make adapters-integration`。单独执行适配器测试前请按 README 明确配置隔离环境，切勿连接业务实例。没有跑过的测试需在交接时注明。
- 个人模式与团队模式都要求登录，测试需从 `adminEnv` 注入随机 `DATADECK_ADMIN_PASSWORD`。保持默认回环监听、同源检查、写入确认和成员接口的服务端权限检查；开放直接 IP 时必须保持 HTTPS 与来源校验，不得退化为明文监听。不得把 SQL 原文、凭据、真实地址或业务数据放进日志、测试样本、提交或 PR。所有示例使用合成数据。
- 数据同步、结构修复和恢复共用写入互斥。涉及目标库写入时，检查预览变化、一次性确认、事务回滚和保护备份。持久化格式升级需要兼容旧数据并提供回退办法。
- 开发和提交代码不包含生产发布权限。生产写入前说明计划、影响、验证和回滚方式，等待明确批准。所有 kubectl 命令显式指定 context，涉及命名空间时也要显式指定 namespace。
