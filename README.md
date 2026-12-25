# DataDeck 数据库工作台

在本机浏览器中连接 MySQL、PostgreSQL、单机 Redis、只读 ClickHouse、Kafka、只读 SelectDB / Doris、只读 Elasticsearch、只读 MongoDB、只读 RabbitMQ 和只读 RocketMQ，也可以直接试用 SQLite 示例库和专用同步目标。Go 后端内嵌 React 页面，一个可执行文件即可启动。默认是个人模式：使用 `admin` 登录后管理全部资产和任务，可通过 HTTPS 绑定指定服务器 IP；也可启用团队模式，增加成员账号、角色分权、只读资产授权和操作审计。

[部署与回滚](deploy/README.md) · [开发与协作](AGENTS.md) · [团队权限](#团队登录与权限) · [数据源](#数据源与资产) · [实时监控](#实时监控) · [性能分析](#性能分析) · [告警中心](#告警中心) · [自动化运维](#自动化运维) · [变更工单](#变更工单) · [数据同步](#数据同步) · [备份恢复](#备份与恢复) · [DBA 巡检](#dba-巡检)

## 启动

使用 Docker 时先从 `.env.example` 创建 `.env`，在受控环境中设置至少 12 个字符的随机 `DATADECK_ADMIN_PASSWORD`，再从仓库根目录运行 `docker compose -p datadeck up -d --build --wait`。默认发布到本机回环端口 7788。配置、持久卷及 Linux systemd、Kubernetes 模板见[部署指南](deploy/README.md)。个人模式也要求登录，请使用受控主机和随机密码。

构建需要 Go 1.26+、C 编译器（SQLite 使用 CGO）、Node.js 22 和 npm。在项目根目录执行以下已验证的本地命令。

```sh
make build
DATADECK_ADMIN_PASSWORD='<至少 12 个字符的随机密码>' ./datadeck
```

打开 [本地工作台](http://127.0.0.1:7788)，使用 `admin` 和刚设置的引导密码登录。首次启动会用引导密码创建 `<sync-state>.team.sqlite` 中的 `admin` 账号；初始化完成后移除 `DATADECK_ADMIN_PASSWORD` 再重启，登录和修改后的密码继续有效。需要换端口时可执行 `./datadeck -port 7789`。按 Ctrl+C 停止。已有二进制时无需重装前端依赖。修改源码后重新构建并重启。

- 页面初始查询只在内存示例库 `shop_demo` 中运行。切换到 `ops_demo`，在「常用命令」中打开服务错误率、慢请求或告警模板。
- 「新建连接」先选引擎，填连接参数，可仅测试连通性。默认启用 TLS 证书验证和只读模式。请使用可信主机和数据库侧的最小权限账号。
- 在编辑器内按 ⌘ / Ctrl + Enter 运行选中内容，没有选区时运行全部文本。每次限一条命令。双击标签可改名，点击表名可在新标签读取前 100 行，展开表后点击字段可插入编辑器。
- 点击结果列头切换升序、降序和原始顺序。双击单元格查看完整值，选中后可复制。结果筛选、排序及 CSV / JSON 导出覆盖所有已返回页。
- 悬停表或视图，点下载图标可单独导出整表 CSV。服务端重新核验名称并对标识符加引号。单次只导出一张表，上限 10 万行、32 MiB、60 秒。任何一项超限均不生成部分文件。
- 默认查询超时 15 秒，默认返回 500 行，设置中最高可调到 60 秒、5000 行。另有每行和每次查询结果约 8 MiB 的数据预算、512 列限制。截断会在界面中显示。返回上限无法限制数据库扫描量，请自行控制查询范围。

## 团队登录与权限

服务启动时总会校验 `<sync-state>.team.sqlite`（默认部署为 `sync.json.team.sqlite`，权限 0600）。**首次启动**（该文件不存在）必须从受控环境注入 `DATADECK_ADMIN_PASSWORD`，随机密码至少 12 个字符、最多 256 字节，用于创建 `admin`。初始化完成后移除引导密码，保留状态卷即可继续登录；已有账号库不会被新的引导密码覆盖，状态卷缺失且无引导密码时拒绝启动。升级旧实例同样会进入需要登录的模式，首次启动前先注入引导密码。

### 个人模式（默认）

`DATADECK_TEAM_REQUIRED` 未设置或为 `false` 时进入个人模式：只有 `admin` 能登录，`/api/team` 成员管理接口关闭，页面右上角的「团队权限」变为只读的「操作审计」。其他成员账号和授权若曾存在会被保留但无法登录，切回团队模式后恢复；若原 `admin` 被停用或降级，个人模式会拒绝启动，要求先在团队模式恢复管理员。资产、同步、比对、备份、巡检和定时任务不按成员授权限制。修改密码或退出仍从右上角账号进入。

个人模式的写操作审批不能依赖第二名管理员：提交工单和复核均以 `admin` 身份记录（申请步骤由当前登录管理员提交），复核时需重新输入**当前登录密码**；若设置了 `DATADECK_CHANGE_APPROVAL_KEY`，改为输入该审批口令。申请人与复核人的署名不再要求不同，请自行遵守外部审批流程，不要把复核密码告知无关人员。个人模式下的收藏和设置保存在浏览器 localStorage，执行历史仍只保存在当前页面内存中。

如遗失 `admin` 密码，先停服备份状态目录，再备份并移走 `<sync-state>.team.sqlite`，按首次启动重新注入 `DATADECK_ADMIN_PASSWORD` 生成新的 `admin`。这会清空已有成员授权和审计记录，但保留资产、任务、备份和工单数据。不要把引导密码写入版本库、命令行历史或日志。

### 团队模式

需要团队协作时，在受控环境设置 `DATADECK_TEAM_REQUIRED=true`，首次启动同样注入 `DATADECK_ADMIN_PASSWORD` 创建 `admin`。详细部署、启用和回滚步骤见[团队部署说明](deploy/README.md#团队模式)。

登录后管理员在[团队权限](http://127.0.0.1:7788/#team)添加成员、调整角色、分配资产、停用或重置密码。账号上限 100，账号名不能更改或复用。成员点击右上角账号可修改密码或退出。请先建立第二个受控管理员账号，用于独立审批和账号恢复。

- **管理员** 管理全部资产、成员、审计和后台计划，仍受生产只读、工单审批和操作确认限制。不能修改自己的角色或停用自己。团队模式的申请人、审批人和执行人由服务端登录信息确定，同一账号不能审批自己的工单。管理员停用或降级会使其参与的待审批、待执行和已预约工单失效。已开始的执行及平台级周期任务不随账号变动自动停止。
- **查询员** 可以查看已授权在线资产的指标、表结构，执行单条只读 SELECT、WITH、受支持的 Redis 只读命令、ClickHouse 或 SelectDB / Doris 只读查询、Kafka 只读命令、Elasticsearch 只读命令、MongoDB 只读命令、RabbitMQ 或 RocketMQ 只读管理命令，并下载当前查询结果。不能使用整表导出接口，不能创建连接、访问全局任务或发起变更。查询可访问的库、表、集合、函数、Redis 键、Kafka 主题、Elasticsearch 索引与集群元数据仍由底层账号权限决定，必须使用专用最小权限账号。
- **观察员** 只看已授权在线数据源及汇总监控，不能查询、查看表结构、会话、锁链或慢 SQL。

可授权普通示例源和已保存的只读资产，支持提前分配离线资产。管理员连接后成员才能访问。临时连接、可写资产和 `sync_demo` 不对成员开放。授权绑定资产 ID、名称、引擎、地址、库名、账号、TLS 和环境。匹配同一指纹的重连保留授权，变更后需重新核对授权。多用户共用实例和连接池，未提供租户或行级隔离。

登录会话由 HttpOnly Cookie 与标签页标识共同验证（HTTPS 模式下 Cookie 标记 Secure），最长 8 小时，每账号最多 8 个会话，服务重启后重新登录。修改角色、授权、密码或停用账号会撤销该成员全部会话，后续请求立即受限。5 分钟窗口内连续 5 次登录失败后限制该账号继续尝试。团队模式下工作台设置和收藏仅在当前页面有效；个人模式的收藏和设置保存在浏览器 localStorage；执行历史在两种模式下都只保存在当前页面内存中。

「操作审计」保留最近 5000 条请求，可按账号、接口、对象和 HTTP 状态码检索。覆盖登录退出、账号和权限变更、查询、表结构读取、导出、写请求及鉴权拒绝。常规 GET 列表及监控轮询不逐次记录。审计使用接口模板、对象编号等摘要，查询对应的 12 位资产编号可在授权列表核对。请求开始前记录，结果更新失败或中断显示「待核实」。HTTP 成功只表示该请求已处理，后台执行结果应在对应工单或任务历史核实。审计不保存 SQL 正文、查询结果、请求体或密码，不具备防篡改能力。

## 数据源与资产

在[数据源](http://127.0.0.1:7788/#sources)中用「新建资产」登记 MySQL、PostgreSQL、Redis、ClickHouse、Kafka、SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 或 RocketMQ。保存只写服务端资产清单，点「连接」才注册在线会话。一次性排查仍可选「新建连接」，临时连接随进程退出清除。两者与示例共用 32 个在线连接名额，最多保存 200 条资产。

- **环境与权限**　生产、预发、测试和开发可分别筛选。搜索覆盖连接名、地址、库名、标签、业务系统、项目、负责人和备注。新资产默认只读且启用 TLS 验证。生产资产强制只读。加载旧档案时停用生产写权限，同一引擎、主机、端口和库名也不能通过临时连接或其他资产开启写入。主机别名、代理地址、未登记的目标或修改环境标签可能绕开目标匹配。环境标签无法替代数据库自身的最小权限控制。
- **密码与重连**　「加密保存密码」「服务启动时自动连接」「连接成功后恢复已启用的告警」三个选项默认关闭。启动重连依赖保存密码，启动时每个勾选的资产尝试一次，最多四个并发。失败后检查检测结果，修正参数后手动连接。未保存密码时可输入一次性密码。编辑时保留原密码需要保持引擎、主机、端口、库、用户名及 TLS 不变。取消保存密码会清除已存密码并关闭启动重连。
- **告警恢复**　仅恢复上次在同一资产上启用、且连接指纹一致的规则，重新计算持续时间。手动暂停的规则不会恢复，缺少钉钉配置时不能恢复需要钉钉的规则。恢复选项在下次连接成功时生效。升级前的规则或临时连接的规则需在对应资产连接后手动启用一次。不会恢复同步写入授权、备份或巡检定时计划。
- **检测与操作**　单条检测和当前筛选下的批量检测会创建短连接，显示最近的耗时、版本和异常。版本读取权限不足时该项留空。批量检测对未保存密码的记录使用空密码，需留意账号锁定策略。状态和检测时间是当前进程的最近结果，持续检测请用告警中心。已连接资产可打开工作台、实时监控、告警配置、巡检和 SQL 数据库备份。修改连接参数、环境或删除之前需先断开，断开仍会检查在途任务。
- **批量导入**　在导入弹窗下载模板，按原表头顺序填入 UTF-8 CSV 或 XLSX 首张工作表。引擎填 mysql、postgres、redis、clickhouse、kafka、doris、elasticsearch、mongodb 或 rocketmq，TLS 填「是」或「否」，留空默认开启。仅支持文本及数值数据，不接受公式、密码列、重名资产或超出 2 MiB 的上传。先核对预览，再确认整批新增。导入只创建只读配置，不连接数据库，不覆盖原记录。Kafka 导入按无认证处理，需要 SASL 的连接请在导入后编辑资产补充认证方式、用户名和密码。Elasticsearch、MongoDB 和 RocketMQ 导入时用户名留空（按无认证处理），需要认证的连接请在导入后编辑资产补充用户名和密码（RocketMQ 为 AccessKey / SecretKey）。RabbitMQ 管理接口必须同时提供用户名和密码，不能通过不含密码列的批量导入创建，请在数据源页新建资产。
- **ClickHouse 只读接入**　连接配置强制只读，协议可选 Native（默认端口 9000）或 HTTP（默认 8123），用户名和库名默认为 `default`，TLS 设置沿用资产配置。表、视图和字段来自 `system.columns` 与 `system.tables`，隐藏 MATERIALIZED VIEW 的内部 `.inner` 表。查询只接受单条 SELECT、WITH、SHOW、DESCRIBE、EXPLAIN 等只读语句，并复用统一的关键词过滤；ClickHouse 没有只读事务，且表函数可访问外部资源，必须在数据库侧使用最小权限账号并限制 `file`、`url`、`remote`、`s3` 等外部访问，不能只依赖界面拦截。
- **SelectDB / Doris 只读接入**　基于 MySQL 协议连接 FE（默认端口 9030），用户名默认 `root`，连接配置强制只读且不提供写入开关。表、视图与字段来自 `information_schema`；查询只接受单条 SELECT、WITH、SHOW、DESCRIBE、EXPLAIN 等只读语句，并复用统一的关键词过滤。SelectDB / Doris 查询不开启只读事务，也不具备传统行锁与一致性快照语义，必须使用数据库侧的最小权限账号，并限制外部 Catalog、表函数及 S3/HDFS 等外部访问。不支持变更工单、数据同步、数据比对、备份恢复、自动建表与执行计划分析。
- **Elasticsearch 只读接入**　默认端口 9200，使用 HTTP/HTTPS 与 Basic 认证；用户名和密码必须同时填写，或都留空使用无认证接入，TLS 默认开启并验证系统根证书。`database` 为可选的默认索引或索引模式（留空表示全部索引，只允许字母、数字、点、下划线、星号和连字符，长度 1–256，不能以 `-` 或 `_` 开头）。工作台只提供受控的只读命令（输入 `HELP` 查看）：`CLUSTER`、`NODES`、`CAT INDICES [LIMIT n]`、`MAPPING [index]`、`COUNT <index>`、`SEARCH <index> [LIMIT n]`；不支持任意 REST 请求、`_search` DSL、聚合、写入、删除或索引管理。表结构树从 `_mapping` 读取索引和字段，默认隐藏点开头的系统索引，仅当默认索引或查询显式以点开头时才列出。`SEARCH` 返回 `_index`、`_id`、`_source` 三列，单次最多 100 条，`_source` 可能包含敏感文档内容。Elasticsearch 没有表级事务快照，不支持变更工单、数据同步、数据比对、备份恢复、自动建表、执行计划分析、自动化检查及整表导出。
- **Kafka 命令接入**　默认端口 9092，认证可选无认证（PLAINTEXT 或 TLS）、SASL/PLAIN、SCRAM-SHA-256 或 SCRAM-SHA-512，启用 SASL 时必须填写用户名和密码；TLS 使用系统根证书验证 Broker 主机名。工作台提供受控的集群、主题、消费组与抽样命令（输入 `HELP` 查看），不提供任意协议请求；表结构树列出主题，点击主题生成 `MESSAGES <topic> LIMIT 10`。非生产可写连接允许创建、删除主题，调整分区数和修改主题配置，每条写入命令需再次确认并在 60 秒内输入完整连接名；`__` 开头的内部主题禁止删除或修改。读取消息与查看元数据不会创建消费组，`MESSAGES` 默认读取各分区最新 10 条，单次最多 100 条，值按 UTF-8 文本或 base64 展示，超过 64 KiB 的单元会截断。平台不包含消息生产、消费组位点重置、ACL 或 Schema Registry 管理，集群权限仍由使用的 Kafka 账号控制。
- **MongoDB 只读接入**　默认端口 27017，单节点直连并关闭自动重试写入；用户名与密码必须同时填写或都留空使用无认证接入（认证源固定为 `admin`），TLS 使用系统根证书验证。`database` 为默认数据库，留空默认 `test`，不能包含 `/ \ . " $ * < > : | ?` 等字符（最长 256 字节）。连接强制只读且不提供写入开关。工作台仅接受受控的 mongosh 风格只读命令（输入 `help` 查看）：`show dbs/collections`、`db.stats()`、`db.serverStatus()`、`db.currentOp()`、`find`/`findOne`/`countDocuments`/`estimatedDocumentCount`/`distinct`/`aggregate`/`getIndexes`/`stats`，以及只读白名单内的 `db.runCommand()`；`find` 默认返回 200 条、最多 1000 条，聚合管道禁止 `$out`、`$merge`、`$function`、`$accumulator` 及 `$lookup` 内嵌写入等危险阶段，不接受 `$where` 等服务端脚本。集合结构通过采样每个集合最多 50 条文档推断字段类型，隐藏 `system.*` 集合；集合超过 5000 个或字段超过 20000 个时停止加载结构。结果不提供整表导出，不支持变更工单、数据同步、数据比对、备份恢复、自动建表、执行计划分析与自动化检查。
- **RabbitMQ 只读接入**　通过 Management HTTP API 连接（默认端口 15672，TLS 时使用 HTTPS 并验证系统根证书），必须填写用户名和密码；`database` 表示默认 vhost，留空默认 `/`。连接强制只读。工作台仅执行受控只读管理查询（输入 `HELP` 查看）：`LIST QUEUES [vhost]`、`QUEUE <vhost>/<name>`（别名 `SHOW QUEUE`）、`LIST CONNECTIONS`、`LIST CHANNELS`、`LIST EXCHANGES [vhost]`、`LIST BINDINGS [vhost]`、`LIST VHOSTS`、`LIST NODES`、`LIST POLICIES [vhost]`、`LIST USERS`、`LIST PERMISSIONS [vhost]`、`OVERVIEW`、`ALARMS`；不支持发布消息、清空/删除队列、确认消息、修改交换机/绑定/用户或任何写操作。结构树列出 Management API 可见队列（每个 vhost 最多 5000 个队列，超过时停止加载并提示缩小范围），不缓存或读取消息正文；单次查询最多 1000 行。不提供整表导出、变更工单、同步、比对、备份、执行计划和自动化检查。
- **RocketMQ 只读接入**　默认连接 NameServer 9876 端口；可选 AccessKey / SecretKey（必须成对填写或都留空使用无认证）与 TLS（系统根证书验证），连接强制只读。内置 NameServer 与 Broker 管理协议客户端，不开放任意协议请求；工作台仅接受 `TOPICS`、`TOPIC <topic>`、`GROUPS`、`GROUP <group>`（别名 `CONSUMERS`）、`BROKERS`（别名 `CLUSTER`）、`LAG [group]`、`HELP` 等只读查询。结构树列出 NameServer 返回的 Topic（含系统 Topic，不读取消息内容），`BROKERS` 展示 Broker、版本、吞吐与运行时信息；`GROUP`/`LAG` 依赖 Broker 已提交的消费位点，尚无提交位点时返回明确提示；本地实测版本为 RocketMQ 5.3.2，启用 ACL/TLS 的集群尚未实测，部分旧版本的逐消费者客户端明细不可用。当前查询结果不可整表导出，不支持修改 Topic/消费位点或发送消息，也不支持变更工单、同步、比对、备份、执行计划和自动化检查。

资产文件和密钥按 `-sync-state` 文件路径隔离，首次保存时生成 `<sync-state>.profiles.json` 和 `<sync-state>.profiles.key`，权限均为 0600。前者用 AES-256-GCM 加密整份资产清单。密钥与密文同时泄露时可以还原清单。请限制状态目录权限，保护主机和备份。资产接口会返回连接参数和负责人等管理信息，不返回密码。本机能访问 API 的进程可使用已保存的连接，勿向非可信用户开放服务。

## 实时监控

从「数据源」点选某个连接的「实时监控」，或直接打开[监控中心](http://127.0.0.1:7788/#live)。默认每 5 秒刷新一次，也可选 10、30、60 秒。两张趋势图可分别切换指标，查看最近 1、5、15 分钟的已采集数据。悬停查看某次采样。暂停后仍可点「立即刷新」，切换到后台或离开页面后停止自动请求。

- **定位阻塞**。先看锁等待和活跃数，点会话的锁等待事件查看阻塞链。箭头从阻塞方指向等待方，点击最上游的会话 ID 查看状态、时长与 SQL 摘要。可按 `#123` 精确筛选会话，也可搜语句片段。优先排查仍持锁的空闲事务。监控页没有终止会话或修改配置的操作。
- **分析慢 SQL**。页面区分当前执行较久的请求与累计耗时排行。当前库的累计排行先按平均耗时取前 20 条，随后在这批记录中按平均耗时筛选，按平均、最大、总耗时或次数排序。趋势时间窗口只影响曲线。累计排行跨越的时间受引擎统计重置和淘汰影响。
- **采样限制**。每个连接同时只执行一轮采集，结果复用 2 秒。单轮限时 6 秒，其中连接探测最多 2 秒，探测延迟包含连接池等待。最多展示 100 个会话、100 条阻塞关系、100 条展开路径。锁关系可能随查询变化，采样之间的短请求可能未被捕获。监控查询自身会产生负载和统计计数。
- **速率和历史**。通过相邻两次累计值的差和实际采样间隔计算速率。首次采样、计数回退、检测到重启、缺少前值或间隔超过 75 秒时，速率显示为「—」。趋势只在服务内存中按连接保留最近 15 分钟的数值，不补采，断开连接或重启后清空。权限不足或未安装扩展时会显示缺失项。
- **快照与隐私**。后端只执行固定的读取操作。会话和慢 SQL 在服务端遮蔽字符串、数字等字面量，管理语句或无法可靠解析的 SQL 只保留类别。显示摘要最长 256 字节，不可直接执行。导出 JSON 包含当前明细及近期数值历史，仍可能含表名、字段名、会话 ID 和业务信息，分享前请核对。实时监控不会保存历史 SQL 文本。

### 各引擎的统计口径

- **MySQL** 使用[全局状态变量](https://dev.mysql.com/doc/refman/8.4/en/server-status-variables.html)。QPS 按 `Questions` 计算，显式事务 TPS 只计 `Com_commit` 和 `Com_rollback`，不含自动提交。运行线程与连接数包含采样连接。缓存命中率按 InnoDB 缓冲池累计逻辑读与物理读计算。当前慢查询区展示 Query 或 Execute 状态持续至少 5 秒的会话，状态时长与语句总执行时间可能不同。锁链取当前库的 [InnoDB 数据锁等待](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-data-lock-waits-table.html)，不含元数据锁。需要相应的 Performance Schema 读权限，缺少 PROCESS 时可能只有阻塞关系而无等待时长。排行来源为[语句摘要](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-statement-summary-tables.html)。
- **PostgreSQL** 连接数为实例级，排除采样进程。活跃会话、锁等待、执行至少 5 秒的查询、累计缓冲区命中率和事务速率取自当前库的[统计视图](https://www.postgresql.org/docs/16/monitoring-stats.html)。TPS 计入提交、回滚和采样事务。事务内空闲会话展示闲置时长与上一条语句。锁链依据 [pg_blocking_pids](https://www.postgresql.org/docs/16/functions-info.html) 及 [pg_locks](https://www.postgresql.org/docs/16/view-pg-locks.html)。完整会话统计需要 `pg_read_all_stats` 等权限。累计排行需要已配置的 [pg_stat_statements](https://www.postgresql.org/docs/16/pgstatstatements.html)，平台不会安装扩展。
- **Redis** 展示实例连接数、阻塞客户端、内存、命令速率、键空间命中率与慢日志条数。耗时排行用 [INFO commandstats](https://redis.io/docs/latest/commands/info/) 的 CPU 耗时聚合，排除常用采样命令。只取 [SLOWLOG LEN](https://redis.io/docs/latest/commands/slowlog-len/) 计数，不读慢日志原文。[CLIENT LIST](https://redis.io/docs/latest/commands/client-list/) 仅保留普通客户端 ID、阻塞标记、空闲时长和最近命令名。连接数未知或超过 1000 时跳过客户端列表。
- **SQLite 示例** 显示工作台的真实请求速率、执行中和已完成的请求、失败数、耗时及读取连接池。以 5 秒为慢请求阈值。按语句类别统计，包含失败请求，不模拟服务端锁链。要查看真实锁链和语句摘要，请选择 MySQL 或 PostgreSQL 连接。
- **ClickHouse** 连接数取 `system.metrics` 中 TCP 与 HTTP 连接合计，内存取 `MemoryTracking`，连接上限取 `system.server_settings` 的 `max_connections`，查询速率由 `system.events` 的 `Query` 累计值计算，并展示当前库活跃 Parts 与未完成 Mutation（`system.parts`、`system.mutations`）。当前查询列表来自 `system.processes`（排除采样自身），慢查询按耗时至少 5 秒统计；不读取 `query_log`、历史慢 SQL 或锁等待，ClickHouse 本身不提供传统行锁。需要相关 `system` 表的只读权限。
- **SelectDB / Doris** 当前连接、运行中查询与当前慢查询（≥ 5 秒）来自 `SHOW FULL PROCESSLIST`，仅反映当前 FE 上当前账号可见的会话（排除采样自身），不读取历史慢查询、查询速率、内存或锁等待。连接上限取 `ADMIN SHOW FRONTEND CONFIG LIKE '%qe_max_connection%'`（需要 ADMIN 权限，读不到时连接占用显示「—」）。「查询耗时」实际为连接探测延迟（Ping RTT）。容量取当前库基础表的 `DATA_LENGTH + INDEX_LENGTH` 估计值。需要 `SHOW FULL PROCESSLIST` 权限，普通账号可能只能看到自己的连接。
- **Elasticsearch** 只读取 `_cluster/health` 与 `_cluster/stats`，不读取索引文档内容或 `_cat` 明细。展示集群状态（绿/黄/红）、节点数量、数据节点数量、未分配分片、活跃/初始化/重定位分片、活跃分片占比、待处理任务、JVM 堆占用、磁盘占用、索引数量、文档总数、集群存储占用、索引数量与「集群探测延迟」。集群探测延迟为 `_cluster/health` 的请求耗时（毫秒），不是查询耗时；没有会话、锁等待、慢查询、SQL 摘要或查询数指标。容量取 `indices.store.size_in_bytes` 集群级总量。需要集群监控读取权限。
- **Kafka** 展示 Broker 数量、用户主题数、分区数、副本不足分区、离线分区，以及按日志末端偏移增量估算的消息写入速率。统计不含 `__` 开头的内部主题；副本不足指 ISR 副本数少于总副本数，离线分区指没有 Leader 的分区。采样只读取集群元数据和末端偏移，不创建消费组、不读取消息内容，也不提供会话、锁、慢查询或容量预测。
- **MongoDB** 连接数、操作速率、运行中与慢操作（≥ 5 秒）来自 `serverStatus` 与 `currentOp`，只返回计数，不读取文档内容、过滤条件或命令参数；副本集延迟取自主节点对成员状态的轮询，单机部署不显示。容量取当前库 `dbStats` 的 `dataSize + indexSize`（不含其它数据库）。需要 `serverStatus`、`currentOp`、`replSetGetStatus` 与当前库统计权限（如 `clusterMonitor`）。采集只返回遥测汇总，不返回集合文档或查询语句。
- **RabbitMQ** 通过 Management HTTP API 读取 overview，展示连接、通道、队列、消费者、交换机数量，就绪/未确认消息数与资源告警数量，以及「集群探测延迟」（overview 请求耗时，不是消息投递延迟）。`queue_totals` 为空时回退汇总队列列表；不读取队列消息正文，不提供会话、锁、慢查询、写入速率或容量预测。需要 monitoring 权限。
- **RocketMQ** 通过 NameServer 与 Broker 管理接口读取集群信息、主题列表、消费组列表与消费进度，展示 Broker 数量、Topic 数量（含系统 Topic）、消费组数量、已提交位点估算的消息积压与写入 TPS。积压依赖 Broker 已提交的消费位点，尚无位点时不显示；不读取消息正文，不提供会话、锁、慢查询、容量预测或副本复制状态。部分指标来自 Broker 运行时接口，无权限时显示缺失或「—」。

## 性能分析

在「实时监控」选中连接。进入「历史与容量」可先点「采样一次」检查权限，确认「开启记录」后，服务端每 5 分钟采一次，关闭页面后继续。「停止记录」保留已有数据。历史采样默认关闭，与实时概览、告警采样相互独立。

- **历史趋势**　最近 24 小时、7 天和 30 天分别按 5 分钟、30 分钟和 2 小时分组，可切换均值和峰值。探测成功只表示 Ping 成功，个别统计视图仍可能无权限。缺失值不补零，断开期间不补采。重连、计数回退、检测到重启或间隔超过 10 分钟时重新建立基线。
- **区间耗时**　MySQL 和 PostgreSQL 对相邻两次采样都在前 20 名的语句按引擎统计标识计算增量，按脱敏摘要合并后展示总耗时前 100 项。可按平均耗时过滤，按调用次数、均值或总耗时排序。首次出现、榜单淘汰和统计重置会造成漏计，相同摘要也可能合并多条语句。Redis 统计命令 CPU 时间，SQLite 统计工作台请求；ClickHouse 只记录查询速率、容量等指标和运行中查询，SelectDB / Doris 只记录探测延迟、连接数、查询数和容量等指标，Elasticsearch 只记录探测延迟、集群状态、分片、JVM 堆与容量等集群指标，Kafka 只记录集群指标与消息写入速率，MongoDB 只记录操作速率、连接、运行中/慢操作、复制延迟与容量等遥测，RabbitMQ 只记录连接、通道、队列、消息与告警等集群指标，RocketMQ 只记录 Broker、Topic、消费组、消息积压与写入 TPS 等集群指标，均不聚合区间 SQL 摘要，也不读取 Elasticsearch 查询语句、MongoDB 文档或消息队列消息正文。
- **容量预测**　MySQL 取当前库可见基础表的数据与索引估算量，PostgreSQL 取当前数据库大小，Redis 取 `used_memory`，SQLite 取已分配页大小，ClickHouse 取当前库活跃分片的 `bytes_on_disk` 合计，SelectDB / Doris 取当前库基础表的 `DATA_LENGTH + INDEX_LENGTH` 估计值，Elasticsearch 取集群统计的 `indices.store.size_in_bytes`（集群级，不按当前索引拆分），MongoDB 取当前库 `dbStats` 的 `dataSize + indexSize`，RabbitMQ 和 RocketMQ 不计算容量预测。选择 7 天或 30 天，至少 3 个小时有数据且时间跨度达到 24 小时才显示预测。按每小时最后一个读数做线性回归，从最近读数推算未来 30 天和触及预算的时间。预算仅在页面测算，不读取宿主机剩余空间，也不触发告警或扩容。
- **锁与事务**　MySQL 和 PostgreSQL 按事务开始时间列出最久的 100 条，标注持锁、等待及双重角色。页面可调整阈值，历史固定统计至少 60 秒的事务。MySQL 事务和死锁为 InnoDB 实例级，读取 `innodb_trx` 和备用计数器 `innodb_metrics.lock_deadlocks` 需要 PROCESS。PostgreSQL 取当前库，事务明细需要 `pg_read_all_stats` 和 `track_activities`。死锁增量按组求和，峰值是组内最大单次增量。当前锁链无法还原已经结束的死锁参与者。
- **执行计划**　在工作台选择 SQL 后点「分析执行计划」，未选择时带入当前标签页。也可在监控页输入单条 SELECT 或只读 WITH。支持 MySQL、PostgreSQL、SQLite 和 ClickHouse，最多 32 KiB、200 个计划节点。ClickHouse 请求 `EXPLAIN` 文本树，不解析估算代价 JSON，提示仅供排查参考。仅请求估算计划，不使用 ANALYZE。SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 暂不支持执行计划分析（工作台不显示入口）。注意全表扫描、排序、临时表等提示，结合实际数据量判断。请使用最小权限账号，避免调用有副作用的函数。平台不保存输入和原始计划，数据库自身仍可能记录查询。

历史文件 `<sync-state>.performance.sqlite` 在启动时创建，权限 0600。保存采样开关、汇总值和脱敏摘要，摘要仍可能含表名、列名。启动时及每小时清理超过 30 天的样本。采样设置按资产 ID、连接名和连接指纹匹配，重建相同临时连接也会继续采样。历史服务不会主动建立连接。若需永久停用，请在断开前点「停止记录」。

## 告警中心

打开[告警中心](http://127.0.0.1:7788/#alerts)，选择「新建规则」。建议先为关键连接设置「连接探测失败 ≥ 1，持续 30 秒，严重」，再按负载增加「连接占用 ≥ 80%，持续 60 秒，警告」。保存并启用后，服务后台每 10 秒检查一次，关闭浏览器后继续工作。没有启用规则时不采样。

- **采样范围**　同一连接的告警规则共用一次只读采样，与实时监控的趋势历史独立。只配置探测失败或延迟时仅做 Ping。其他指标按引擎读取汇总统计，跳过会话明细、锁链和语句排行。可选 MySQL 慢查询增长、PostgreSQL 活跃会话和锁等待、Redis 阻塞客户端及内存用量、ClickHouse 运行中查询、当前慢查询（≥5 秒）、查询速率、已用内存、活跃 Parts 和未完成 Mutation、SelectDB / Doris 运行中查询、当前慢查询（≥5 秒）、连接数与连接占用，Elasticsearch 的集群健康状态（红 0 / 黄 1 / 绿 2，低于 2 告警）、节点数量（低于 1 告警）、未分配分片、JVM 堆占用、磁盘占用、探测延迟与连接探测失败，Kafka 的 Broker 数量（低于 1 告警）、副本不足分区、离线分区和消息写入速率，MongoDB 的连接数、运行中操作、当前慢操作（≥ 5 秒）、复制延迟与探测延迟，RabbitMQ 的连接数、队列数、就绪消息、未确认消息、资源告警数量与探测延迟，以及 RocketMQ 的 Broker 数量（低于 1 告警）、Topic 数量、消费组数量、消息积压与探测延迟等。连接占用使用连接数除以连接上限，Redis 内存单位为 MiB。采样本身会产生少量请求。探测超时也可能由平台连接池繁忙导致。
- **触发与恢复**　持续时间可设 0 到 86400 秒。0 表示首次命中即触发，其余在连续命中达到指定时长后的首个采样点触发。速率需要相邻两次有效计数。缺值或采样间隔超过 20 秒会打断待触发计时。已触发时，缺值保留告警，首次有效正常读数才算恢复。建议另配连接探测失败规则，避免数据库不可达时仅看到业务指标缺失。
- **抑制**　重复提醒间隔为 0 时同一异常只提醒一次，可设 1 到 1440 分钟。维护期可按规则静默 15 分钟、1 小时、4 小时或 24 小时。静默期间继续判断，记录触发和恢复，停止推送。静默中首次触发且到期仍异常的规则会在下一次有效异常采样时提醒。已发出的请求无法撤回。
- **通知**　默认仅记录。使用[同一个钉钉机器人](#钉钉失败告警)，按规则勾选「钉钉推送」和「恢复通知」。推送包含规则 ID、引擎、级别、指标值、条件和时间，不含自定义名称、地址、SQL 或数据库错误。按 ID 搜索可定位规则和事件。仅在本次异常已有成功投递且恢复时未静默的情况下发送恢复通知。与同步告警共用每分钟 20 次尝试上限，失败可查回执，不自动重发失败消息。
- **保存与停用**　最多 100 条规则，保留最新 300 条事件。规则名、连接名、指纹、静默期限及事件以 0600 权限原子写入 `<sync-state>.alerts.json`，不保存连接口令或钉钉凭据。编辑、暂停、删除或手动断开会结束当前告警，不发送恢复通知。重启后仅按[资产设置](#数据源与资产)恢复匹配的规则，待发送的旧消息标记为中断。其余规则需手动启用，连接指纹不同需重新编辑。删除规则保留已有事件。

## 自动化运维

打开[自动化](http://127.0.0.1:7788/#automation)，选择检查类型和在线连接。保存后默认暂停，先点「立即执行」核对读数，再启用计划。可按服务端本地时间每天执行或每 1 至 10080 分钟执行一次。间隔从启用或上轮定时检查结束时计算。网页关闭后调度继续，服务重启、连接断开后必须手动启用。暂停只影响后续计划，停止本轮会单独取消当前检查。

- **定时 SQL** 仅接受一条不超过 32 KiB 的 SELECT 或只读 WITH；ClickHouse 和 SelectDB / Doris 连接支持定时 SQL，不支持一致性校验或复制监控。Kafka、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 不支持自动化检查，包括定时 SQL。按返回行数判断时最多读取 10000 行。检查聚合值时选择「单个数值」，结果必须为单行单列有限数值，按双精度比较。示例可在 `shop_demo` 查询 `SELECT COUNT(*) FROM orders`，选择「单个数值」和低于 100，正常读数为 360。仅使用最小权限账号，禁止在任务中写凭据、调用有副作用的函数或选取敏感信息。
- **一致性校验** 对 1 至 20 张同名表逐表读取两端快照，复用[数据比对](#数据比对与已有表结构同步)的主键匹配规则。ClickHouse、SelectDB / Doris、Elasticsearch、Kafka、MongoDB、RabbitMQ 和 RocketMQ 不参与一致性校验。记录行数和缺失、多出、变化计数，不保存样本，不执行修复。缺表、超时或只能核对行数时显示未完成。两端快照时间可能不同，有持续写入时应在低峰期复核。
- **复制监控** MySQL 副本通过 `SHOW REPLICA STATUS` 检查 I/O 和 SQL 线程、最大秒级延迟，需 REPLICATION CLIENT。PostgreSQL 需要完整统计权限，主库检查直连通道的 streaming 状态、最大回放延迟和最大 WAL 积压，备库检查 WAL 接收进程及本地已接收未回放的字节数。备库指标无法反映尚未传输的 WAL。角色不符、通道不足、线程异常或达到任一阈值时标为异常。空闲时 `replay_lag` 可能为空，读数不完整不会被视为正常。ClickHouse 和 SelectDB / Doris 没有传统主从复制协议，不提供复制监控；Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 也不提供自动化复制监控；Kafka 的副本不足分区可在实时监控、告警和巡检中查看，自动化不提供复制监控。MongoDB 的副本集延迟可在实时监控、告警和巡检中查看。
- **通知** 按任务选择是否复用[钉钉机器人](#钉钉失败告警)。仅定时检查首次异常或未完成时推送，持续异常抑制，已通知的问题恢复时再推送。发送失败后至少间隔 10 分钟，在后续定时检查仍需通知时重试。消息仅含任务 ID、检查类型、状态和时间，可按 ID 搜索。手动检查不推送。

最多 100 个任务，同时执行 4 个，同一任务不重入，每轮最多 60 秒。每个任务保留最近 30 条摘要，编辑会清空旧记录。任务定义、SQL、表名及选定的计数或数值加密存放于 `<sync-state>.automation.json`，独立密钥为 `<sync-state>.automation.key`。两份文件权限均为 0600，需成对保管。可通过任务编辑页读取 SQL，本机其他进程也能访问接口。写操作只能通过现有受控流程执行。

## 变更工单

打开[变更工单](http://127.0.0.1:7788/#changes)，选择「新建演练工单」即可在隔离的 `sync_demo` 上演练。也可从工作台运行受支持的写语句，平台会带入选中的 SQL 和连接，等待评估。直接调用 `/api/query` 不能提交 SQL 写入。ClickHouse、SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 均为只读接入，不支持写入或变更工单（MongoDB、RabbitMQ 和 RocketMQ 不提供 SQL 写语句）。

1. **评估风险**。选择已连接的非生产可写 MySQL、PostgreSQL 或演练库。支持单行 `INSERT INTO 表 (列, ...) VALUES (常量, ...)`、`UPDATE 表 SET 列 = 常量 WHERE 列 = 常量` 和 `DELETE FROM 表 WHERE 列 = 常量`。多个等值条件用 AND 连接。仅支持普通英文标识符、数字、单引号字符串及写入值 NULL，字符串内的单引号用两个单引号表示。PostgreSQL 未指定模式时使用 public。单条上限 32 KiB。
2. **核对影响**。更新和删除必须命中 1 至 1000 行。拒绝修改主键、未按主键定位的整表修改、多语句、手写 DDL、表达式、子查询和跨表写入。删除及不按完整主键定位的更新标为高风险。仅允许可以备份并恢复的普通表，拒绝可检测到的触发器和被外键引用的表。评估和复核需要读取整张表，执行及回滚会锁表，适用于维护窗口内的小表。MySQL 需 InnoDB 和严格模式，归档和变更会话使用 UTC。
3. **提交与复核**。填写申请人和原因，复核人查看原文和命中行数，填写不同署名与审批意见，可通过或驳回。待审批和待执行均可撤销。工单提交后 30 分钟内有效，断开或重启失效。可设置服务端 `DATADECK_CHANGE_APPROVAL_KEY` 要求审批时输入独立口令，默认未设置。团队模式要求不同的管理员账号。个人模式统一以 `admin` 记录，复核时必须重新输入当前登录密码（设置审批口令时则输入口令），不再要求第二名署名。管理员有重置其他成员密码的权限，正式审批仍需走组织流程。
4. **备份并执行**。填写操作人和完整连接名。服务端与同步、修复、恢复共用目标写入互斥，重新核对连接、语句、表结构及数据。无论备份页的可选开关如何，都会先创建并校验本地整表保护备份。备份或执行前审计保存失败会停止变更。服务端从列名和绑定参数重新生成 SQL，事务内核对数据和影响行数，失败时请求回滚。超时、连接中断或结果待核实时，请核对目标数据与备份，禁止直接重试。
5. **撤销已提交变更**。点「预览回滚」，核对备份、现有行数和恢复 SQL，5 分钟内输入操作人及完整连接名确认。将先保护当前表，再在事务中整表恢复并回读校验。工单回滚要求原目标、原备份和变更后数据指纹匹配，发现后续写入时停止，需另行对账。不会回退自增计数、序列或外部副作用。不要在回滚期内删除保护备份。

**预约执行** 在已审批工单内填写操作人、完整连接名和浏览器本地时间，点击「确认预约执行」。只允许在原 30 分钟有效期内执行一次，留空则按原流程立即执行。预约开始前可撤销整张工单。到点再次校验连接、权限、互斥、表结构与数据并执行保护备份。错过时间超过 30 秒、断开连接或服务重启均不补跑，失败不自动重试。生产资产仍禁止写入。

工单记录以 0600 权限写入 `<sync-state>.changes.json`，最多保留 500 张，优先清理已结束的旧单。记录署名、申请原因、审批意见、时间、状态、参数化语句、影响行数、目标指纹及备份 ID。SQL 原文仅在当前服务进程内用于待办和执行，不写入工单文件。备注和署名按原文保存，请勿填写凭据、SQL 或业务数据。服务重启时未结束的执行标记为结果待核实。此记录不覆盖查询、Redis、同步和独立恢复等其他操作，也不具备防篡改能力。

## 数据同步

在顶部打开[数据同步](http://127.0.0.1:7788/#sync)。第一次进入会直接显示新建表单。可用 `shop_demo` 做源库、`sync_demo` 做目标库，勾选 `orders` 和 `customers`。选增量同步并保留默认的 `id`。创建仅保存任务，点击「立即执行」并输入目标连接名才会写入。首次处理 377 行，无新增时再次执行处理 0 行。展开「任务详情」可查看每表行数、游标和最近 30 次执行，点击表名预览目标数据。专用示例目标仅同步引擎可写，内存数据和示例游标随服务重启重置。

### 缺失目标表的建表预览

1. 选择 `shop_demo` → `sync_demo`，勾选标为「待建表」的 `inventory` 和 `warehouses`。可以同时勾选已有表，只有缺失表会进入「预览建表 SQL」。
2. 逐表核对 SQL、主键顺序、索引、默认值和提示。可复制全部 SQL。预览和取消均不写库。SQLite 示例库没有原生字段注释，MySQL 和 PostgreSQL 会显示并创建字段注释。
3. 在 5 分钟内输入目标连接名 `sync_demo` 并点击「确认建表」。后端复核源表、目标对象和 SQL，预览失效、结构变化或表已存在时拒绝执行。确认凭据只用一次，接口不接收自定义 SQL。
4. 成功后自动刷新表单，仅新增空表。创建任务、立即执行和启用定时仍需单独操作。只选这两张表做全量同步，首次共写入 6 行。定时任务遇到表丢失会暂停，不会自行重建。

已验证 MySQL 8.4 和 PostgreSQL 16 同引擎及双向建表。支持常用字段类型、非空属性、复合主键、普通和唯一索引、常量及常用时间默认值和字段注释。跨引擎需核对数值范围、时区、字符集和排序规则。目标 PostgreSQL 上的自增列采用 `GENERATED BY DEFAULT AS IDENTITY`，同步显式 ID 后，独立写入前先校准目标序列。不复制外键、检查约束、触发器、分区定义、序列当前值和权限。生成列、条件或表达式索引、无法安全转换的默认表达式等需手工建表。

ClickHouse 源表映射到 MySQL 或 PostgreSQL 时，整数、浮点、Bool、String、Enum8/16、IPv4/IPv6、UUID、Date/Date32、DateTime/DateTime64（最多 6 位小数，按 UTC）、Decimal 及 Nullable/LowCardinality 包装会生成对应目标类型：Enum 映射为 LONGTEXT/TEXT，IPv4/IPv6 映射为 VARCHAR(45)，String 映射为 LONGTEXT/TEXT；MySQL 的无符号整数保留 UNSIGNED，PostgreSQL 的 UInt16/UInt32 升位为 INTEGER/BIGINT，UInt64 映射为 NUMERIC(20,0) 并给出提示。超过目标精度或无法安全映射的类型不生成 SQL。ClickHouse 排序键不是唯一约束，不生成主键或二级索引，并提示时间字段按 UTC 写入。SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 不参与同步建表。

建表前确认目标账号有相应权限，记录待建表清单并完成变更审批。PostgreSQL 和 SQLite 使用整批事务。**MySQL 每张表单独提交**，失败时保留已建表，先刷新核对实际结果，再预览剩余表。回滚前暂停任务、确认没有并发写入，核查数据和依赖，完成备份并另行审批后仅移除本次新建且确认可删除的表。平台不会自动删表。

### 接入与行为

- 支持 MySQL、PostgreSQL 同引擎及跨引擎同步，以及 ClickHouse 作为只读源库向可写的 MySQL、PostgreSQL 或 SQLite 目标同步。外部源库建议使用只读账号，目标库需在新建连接时显式关闭只读模式。Redis、Kafka、SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 不参与表同步。示例库与外部连接隔离。
- **ClickHouse 源库**　只支持作为同步源，目标须为可写的 MySQL、PostgreSQL 或 SQLite（含演示目标 `sync_demo`）；不能作为目标。只支持全量同步，不支持增量（排序键不保证唯一）。ClickHouse 不提供事务快照，按批直接查询读取，并发写入时各批可能看到不同时间点的数据，源端需评估查询并发与负载。只接受标量类型：整数（Int8–64、UInt8–64）、Float32/64、Bool、String、Date/Date32、DateTime/DateTime64（最多 6 位小数）、Decimal/Decimal32–128、Enum8/16、IPv4/IPv6、UUID，以及 Nullable 与 LowCardinality 包装。Array/Map/Tuple/Nested 等复合类型、FixedString、Int128/UInt128/UInt256、Time/Time64、JSON 等无法安全映射的类型会被拦截；含 MATERIALIZED/ALIAS/EPHEMERAL 生成列的表拒绝同步或自动建表，请手工处理。ClickHouse 表没有 schema 命名空间，按表名匹配目标同名表。
- 创建任务时目标需有同名表。缺失时可先预览并确认建表，已有表不会自动改结构。PostgreSQL 到 PostgreSQL 保留 schema，MySQL 到 PostgreSQL 目标为 public，目标 schema 须已存在。写入 MySQL 时去掉源 schema。每个任务最多 100 张表，不复制视图。目标生成列、同库复制、非 InnoDB 的 MySQL 目标表会被拦截。两端字段名和基本类型需匹配。长度、精度、时区、约束及触发器等仍需在接入前核对。执行前会复核表结构及可见的触发器和级联删除风险。
- **全量同步会删除所选目标表原有数据**，包含仅存在于目标的行。按父表到子表顺序勾选，系统逆序 DELETE、正序写入并校验行数。整批目标表使用一个事务，任何一张表失败均不提交。MySQL 和 PostgreSQL 源库使用只读快照，ClickHouse 源按批直接查询；每批最多 200 行，单次最长 30 分钟。请留意大事务、锁等待及日志空间。源端查询账号应能读取完整数据。
- 增量同步要求两边有一致的主键（ClickHouse 源不支持增量）。每张表单独选非空、有序的整数或时间字段。首次合并全部现有行，后续以主键匹配更新或插入。单列整数主键按 `>` 读取，只追新增。其他游标以 `>=` 重读边界，处理行数包括重复合并的记录。推荐使用每次写入都更新、有索引的 `updated_at`。如源表允许回填旧值、事务乱序提交或游标回退，应安排额外对账。此功能不解析 binlog / WAL，不捕获物理删除。增量任务之间不共享游标。
- 目标事务提交成功后才更新游标。目标提交和本机记录落盘跨两个存储，中断时可能重读，无法保证恰好一次。提交状态未知时先核实目标数据。最终失败暂停调度。取消会请求回滚尚未提交的事务。已提交的变更需要用事先准备的备份恢复。

### 同步任务监控

打开[数据同步](http://127.0.0.1:7788/#sync)，有任务时直接进入监控页。首次使用可以先创建一个从 `shop_demo` 到 `sync_demo` 的任务。可按运行中、等待重试、需处理和已启用定时筛选，也可以输入任务 ID、名称或连接名搜索。任务详情保留最近 30 轮的执行记录、每次失败原因、用时、成功行数、平均速率和告警回执。

- 运行时约每 0.9 秒刷新，空闲时约每 4 秒刷新。进度包含预检、统计、全量清理、传输、校验和提交。总行数来自与传输相同的源库只读快照，每张表会多执行一次 `COUNT(*)`，增量计数复用游标条件。大表须评估统计、排序和快照成本。
- 已处理行数表示本次尝试中写完的批次。进度到 100% 后仍需确认提交。实时速率使用最近约 10 秒的样本，预计剩余时间仅估算剩余行的传输时间，未覆盖锁等待、校验和提交。没有有效样本时不显示估算值。成功后的平均速率按提交行数和本轮总耗时计算，含重试等待。
- **自动重试默认关闭**。按任务配置 1 至 3 次额外尝试，首次等待 5 至 300 秒，默认 10 秒，每次翻倍，单次等待最多 300 秒。立即执行和启用定时均会在确认框列出授权范围。包含重试的一整轮限时 30 分钟。
- 仅对已识别的临时异常（如连接中断、死锁、锁超时）在未开始写入或已确认回滚后重试。每次重新预检和建立快照，沿用上次已提交的游标。全量会重新执行整批替换。约束或权限错误、结构变化、取消、提交或回滚状态不明均不自动重试。等待期间保留目标连接的写入互斥，点「停止执行」可中止等待。最终失败后先检查原因并比对目标数据，再决定是否重新执行和启用定时。

### 钉钉失败告警

默认关闭。启动服务前通过进程环境注入配置，重启后在新建或编辑任务时勾选「钉钉失败告警」。服务端只向页面提供配置状态，不回显凭据。不要把 Webhook 或加签密钥放入代码、查询收藏、命令历史或任务文件。

- `DATADECK_DINGTALK_WEBHOOK` 使用钉钉群自定义机器人的完整 HTTPS Webhook，域名为 `oapi.dingtalk.com`，路径为 `/robot/send`，仅保留 `access_token` 查询参数。
- `DATADECK_DINGTALK_SECRET` 在机器人启用加签时填入，`DATADECK_DINGTALK_KEYWORD` 在需要匹配关键词时填入。关键词会显示在消息中。配置依据见[钉钉机器人安全设置](https://open.dingtalk.com/document/dingstart/customize-robot-security-settings)和[发送群消息](https://open.dingtalk.com/document/development/custom-robots-send-group-messages)。
- 最终失败、调度触发失败或执行记录保存异常时异步投递。中途自动恢复和手动停止不告警。内容仅含 DataDeck 标识、可选关键词、任务 ID、故障类别、时间和尝试次数。详细错误留在本机，按任务 ID 检索。发送超时 5 秒，本进程每分钟最多尝试 20 条。投递失败不触发数据库重试。服务重启时，未收到回执的通知标记为中断，不自动重发。
- 本地验证使用模拟 HTTP 回执，未向真实群发送消息。上线前需按审批核对群、关键词、签名和出口限制。停用时先暂停计划，再关闭该任务告警并保存。如需完全移除机器人，撤销服务端环境变量并重启。重启后需重新连接数据库并确认定时计划。

### 定时计划与回滚

支持手动、固定间隔（1 至 10080 分钟）和每天指定 HH:mm。定时计划初始暂停，点击「启用定时」并确认目标连接名才会授权后台反复写入。固定间隔从启用时间或上轮完成时间起算，手动运行也会重置下一次时间。每日计划以服务端本地时区计算。服务运行时无需保持网页打开。同一目标连接的任务不会并发写入。暂停只阻止下一轮，停止执行会取消当前任务并暂停定时。服务重启、断开连接或同步失败后，需重新确认启用，不自动补跑。

默认保存到工作目录下的 `.datadeck/sync-端口.json`，可用 `-sync-state` 指定独立路径。单个文件仅限一个服务实例。文件以 0600 权限原子替换，含连接名、配置指纹、表名、游标和执行记录，不保存账号口令或表数据。重新接入时须匹配原名、引擎、主机、端口、库名、账号及 TLS 配置。编辑名称或执行计划会保留游标，修改库表、模式或游标列请新建任务。删除任务会删除任务历史及游标，不修改目标数据。

生产执行前先核对读写方向、范围、时间窗口、备份可恢复性与审批授权。建议先在隔离库演练恢复。若需回滚，先暂停计划、停止正在执行的任务，确认事务状态，在停写窗口按备份恢复受影响的目标表并对账，重新评估增量起点后再启用。

## 数据比对与已有表结构同步

打开[数据比对](http://127.0.0.1:7788/#compare)，或从同步任务详情跳转到对应表。一次选择一张同名表，两端都可使用只读连接。示例选择 `shop_demo` → `sync_demo` 的 `products`，点击「开始比对」。初始两端各 12 行，其中 10 行相同。目标缺少 `id=12`，`id=2` 的价格不同，仅目标有 `id=99`，还缺一个普通索引。修复数据和变更结构分别预览、分别确认，成功后自动重新比对。

ClickHouse 与 SelectDB / Doris 不参与数据比对、修复和结构变更：ClickHouse 排序键不是唯一约束，也没有事务快照；SelectDB / Doris 为只读接入，不提供结构迁移与数据修复。Elasticsearch 没有表、主键与结构迁移语义，Kafka 是消息日志，MongoDB 是文档模型、没有固定的表结构与 SQL 快照语义，RabbitMQ 和 RocketMQ 是消息队列、没有表快照，均不参与表结构比对、数据比对、修复和结构变更。

- 比对按源表列名对齐，按主键有序读取两端快照。支持整数、文本、UUID、二进制、日期时间主键及其组合。每 500 个主键校验一块，分块按两端主键并集计算，同时逐行核对各列。SQL NULL 与空字符串分开处理，整数和定点数避免转成浮点数。没有主键、主键不一致、字段不匹配时，只提供行数与结构结果。
- 明细每类最多显示 100 行、每行 12 个字段，长值最多显示 160 个字符。统计覆盖已完成的整表扫描。两端快照各自建立，数据范围受账号可见性影响。并发写入、排序规则、JSON 文本表示、时区和浮点精度可能影响结果。对账前建议暂停写入或对齐两端数据时间点。
- 比对、数据修复预览及确认都会重新扫描，单次请求限时 60 秒。大表或复合文本主键可能产生额外排序、网络和快照开销。中断或超时不得据此认定全表一致。差异明细和预览可能包含业务数据，页面不存入查询历史，复制 SQL 前请核实数据使用范围。

### 修复范围和回滚

仅可写目标连接或专用示例目标可以修复。核对 SQL，在 5 分钟内输入目标连接名确认。确认仅接受一次性凭据和连接名。后台重新核验当前计划、表结构和待更新旧值，变化时需重新预览。不同修复与建表共用目标写入互斥检查，不推进同步游标。

- **数据修复**按主键补缺行、更新值不同的记录，不删除目标独有记录。页面筛选只改变显示范围。每次按主键顺序最多处理 200 行，预览 SQL 与待更新旧值总预算 2 MiB。执行时使用参数绑定，逐条锁定待更新行并核对旧值，写后回读。唯一键冲突、校验失败等会回滚整批。超出一批可再次比对并确认。使用 PostgreSQL 自增列时，独立写入前核对序列。
- **结构变更**比对字段类型、非空、默认值、字段注释、主键与索引。按目标方言生成 SQL，可以新增允许 NULL 或有受支持常量默认值的非主键列、扩宽部分非主键字段、补普通 B-tree 索引。新增列默认值会影响已有行。类型扩宽覆盖同符号整数、VARCHAR 和小数位数不变的 DECIMAL / NUMERIC。SQLite 示例仅支持加列和补索引。删列、缩窄类型、改主键、改唯一约束和已有列注释等仅展示，需人工核对。未覆盖外键、触发器、权限等对象。结构变化后须重新核对原有同步任务，签名变化时需新建任务。
- 生产操作前取得明确审批，暂停相关定时计划，记录原表定义、受影响主键和旧值，验证备份可恢复。结构变更可能锁表。PostgreSQL 与 SQLite 结构变更走事务，MySQL 合为一条 ALTER TABLE，执行成功即提交。提交状态不明时先核对目标库。已提交变更需要回滚时，停写并确认依赖，按审批把受影响数据与表结构从备份恢复，再重新比对。避免直接删列或缩窄字段导致二次数据损失。

## 备份与恢复

打开[备份恢复](http://127.0.0.1:7788/#backup)。本地演练可以选 `shop_demo` 的 `products`、`inventory` 两张表，立即备份，点「恢复」并预览到 `sync_demo`。初始状态下，前者将覆盖原有的 12 行，后者将新建并写入 4 行。展开表名查看 DDL 和参数化写入 SQL。取消预览不会执行变更。

- **备份范围**支持 MySQL InnoDB、PostgreSQL 独立普通表和 SQLite 示例库；ClickHouse、Kafka、Redis、SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ 与 RocketMQ 不参与备份恢复（ClickHouse 无一致性事务快照且未启用写入恢复，Kafka 不提供表级归档，SelectDB / Doris 为只读接入，Elasticsearch、MongoDB 与 RocketMQ 不提供表级归档与写入恢复，RabbitMQ 为只读管理接口）。整库按运行时账号可见的普通表清单处理，指定表计划固定选表。读取同一份只读快照，按表流式压缩，包含行数据和可重建的字段、主键、索引、默认值及注释。MySQL 归档专用会话使用 UTC 读写 TIMESTAMP。归档生成后回读文件核对 SHA-256。
- 这是逻辑备份，排除视图、触发器、外键、权限、序列当前值等对象，不包含 Redis、binlog 或 WAL。遇到 PostgreSQL 继承、分区、规则、启用行级安全的表，或无法重建的结构会停止。请避免备份期间改表。整库上限与结构浏览一致，最多加载 2 万个字段，单表至多 512 列。
- **计划和清理**按服务端本地时间每天执行，创建即启用，服务必须在线。保留 1 至 100 份，成功后只清理同一计划超额的本地旧副本。手动和保护备份需手动清理，删除计划不删归档。断开源连接或重启服务后需重新启用。一次只运行一个归档、传输或恢复任务，后台任务限时 2 小时。
- **恢复**只允许同引擎可写连接，演示库仅能恢复到 `sync_demo`。可选整个归档或其中部分表。恢复预览会读取整个归档和所选目标表，限时 60 秒。确认目标、表名、覆盖行数和 SQL 后，在 5 分钟内输入目标连接名。一次性确认绑定本次预览，执行前再次校验归档、结构和内容，同样行数下的值变化也会拦截。
- **覆盖风险**已有表保留结构，恢复会删除表内全部旧数据，包括目标独有行。覆盖前强制生成本地保护备份，失败就停止。缺表按归档生成建表 SQL。所选表数据在同一事务中写入，回读核对行数和内容摘要后才提交。PostgreSQL 和 SQLite 建表与写入同事务。MySQL 需严格模式，建表单独提交，中途失败可能留下空表。写入显式 ID 后须核对 PostgreSQL 序列。
- **高风险操作前备份**默认关闭。开启后，全量同步、比对修复和已有表结构变更先备份涉及的目标表。变更工单和覆盖恢复始终先备份目标表。此开关不覆盖跨库影响、Redis、Kafka、SelectDB / Doris、Elasticsearch、MongoDB、RabbitMQ、RocketMQ、增量同步或平台外操作。保护备份使用原操作的超时预算，备份失败或备份服务忙会阻止写入。
- **回滚**生产写入需另行审批。先暂停相关任务，停写并确认上次提交结果。若需撤销覆盖，在备份清单中找到对应时间的「保护备份」，先在隔离库恢复核对，再经授权按原目标预览、确认恢复和对账。保护备份只包含原来存在的表，不自动移除新增表或撤销结构变更。涉及 DDL 时需另备原始定义和反向变更方案。核实序列、关联约束和同步游标后再恢复写入。

### 归档保管与 S3 / MinIO

默认目录为 `.datadeck/sync-7788.json.backups/`，随 `-sync-state` 路径变化，可用 `-backup-dir` 单独指定。新目录权限为 0700，文件为 0600，单目录只供一个服务实例使用。**归档压缩但未加密**，可包含业务数据、表结构和注释。使用受控加密存储，关注磁盘余量和目录访问权限。

请将 `catalog.json` 与 `<ID>.ddbak` 成套保管，清单含校验值和远端副本记录。迁移时先停服务，在独立目录恢复可信清单和原名归档，再指定该目录启动。网页下载文件名多了 `datadeck-` 前缀，放回目录时去掉前缀。当前仅支持清单中已有的归档，不能从未知文件直接导入，也不会从桶里扫描并重建丢失的清单。

对象存储默认关闭。需由服务进程环境提供 `DATADECK_S3_ENDPOINT`、`DATADECK_S3_BUCKET`、`DATADECK_S3_ACCESS_KEY`、`DATADECK_S3_SECRET_KEY`。可选 `DATADECK_S3_REGION`（默认 `us-east-1`）、`DATADECK_S3_PREFIX`（默认 `datadeck`）和 `DATADECK_S3_SESSION_TOKEN`。端点使用无路径的 HTTPS 根地址，仅回环允许 HTTP。使用路径式寻址，目标桶需支持条件写入，给指定前缀的读写权限即可。凭据不要写入仓库或命令历史。

勾选上传或手动上传前需核对数据外发授权。单个对象限 5 GiB，请求超时 30 分钟，键为 `<前缀>/<ID>.ddbak`，使用条件写入避免覆盖。上传失败保留本地文件。清理本地副本后可「取回本地」，校验通过再发布。远端对象不会由平台删除，需独立设置保留策略。变更桶或前缀前请先处理已有副本，取回使用当前服务配置。

## DBA 巡检

打开[DBA 巡检](http://127.0.0.1:7788/#inspection)，选择连接后点「立即巡检」，或按连接启用每日巡检。使用固定只读检查，支持按状态筛选、查看历史和导出完整文本报告。权限不足、指标缺失或采集超时会标为「未采集」。连接占用达到 80% 提示关注，达到 95% 提示异常。长事务按 60 秒统计，复制延迟按 10 秒和 60 秒分级。

- MySQL 检查连接、锁等待、长事务、慢查询累计次数、当前库前五大表、未用索引和复制线程。慢查询取自 `Slow_queries`，计数可能重置。复制状态见 [MySQL SHOW REPLICA STATUS](https://dev.mysql.com/doc/refman/8.4/en/show-replica-status.html)。
- PostgreSQL 统计当前库运行至少 5 秒的活跃请求、锁等待、长事务、大表和未扫描的非唯一索引。主库查看有采样的最大 `replay_lag`，备库显示已接收未回放的 WAL 字节数。部分项目需 `pg_read_all_stats`，详见 [PostgreSQL 统计视图](https://www.postgresql.org/docs/16/monitoring-stats.html)。未使用索引需结合计数重置时间和完整业务周期核实，不应据此直接删除。
- Redis 检查内存、连接、阻塞客户端、复制链路与慢日志条数。SQLite 示例检查完整性、外键、缺失主键、表和索引数及占用。
- MongoDB 检查副本集状态、主节点、复制延迟（10 秒提示、60 秒异常）、慢操作（≥ 5 秒）、连接占用（80% / 95%）、当前库集合数量与数据大小；单机部署不适用副本集检查项。慢操作取自 `currentOp`，只返回计数，不读取文档内容、过滤条件或命令参数。
- RabbitMQ 检查节点运行状态、资源告警、队列数量、连接数、消息积压（就绪 + 未确认，10000 条提示、100000 条异常）与 vhost 数量，数据来自 Management API；不读取消息正文。
- RocketMQ 检查 Broker 数量、Topic 数量、消费组数量、消息总积压（10000 条提示、100000 条异常）、Broker 磁盘使用率（80% / 95%）与 Broker 版本。积压按 Broker 上报的已提交消费位点估算，尚无位点的消费组不计入；无运行时数据时显示「未采集」。
- ClickHouse 检查运行中查询、当前执行至少 5 秒与 60 秒的查询数、当前库前五大表数据占用、未完成 Mutation、Replicated 表复制延迟与只读副本、`system.disks` 磁盘占用，以及连接占用（`system.processes` 相对 `max_concurrent_queries`）。不读取 `query_log` 历史；单机没有 Replicated 表时复制状态显示「无复制表」。
- SelectDB / Doris 检查当前连接、运行中查询、慢查询（≥ 5 秒）与长查询（≥ 60 秒）、连接占用（`qe_max_connection`）、FE/BE 存活节点数，以及当前库前五大表的数据与索引占用估计。进程与会话来自 `SHOW FULL PROCESSLIST`，仅反映当前 FE 和当前账号可见范围；节点与配置读取需要 ADMIN 权限，缺少时对应项显示「未采集」。不读取历史慢查询、审计日志或 SQL 原文。
- Elasticsearch 检查集群健康状态（绿/黄/红）、节点数量、活跃分片、未分配分片、重定位/初始化分片、索引数量、文档总数、JVM 堆占用与磁盘占用。数据来自 `_cluster/health` 与 `_cluster/stats`；只读集群级统计，不读取文档内容、查询语句或审计日志。缺少监控权限时对应项显示「未采集」。
- Kafka 检查 Broker 数量、Controller、用户主题数量、分区数量、副本不足分区、离线分区与消费组数量。副本不足标为关注，离线分区标为异常；统计不含内部主题，不读取消息内容。缺少集群元数据或消费组列表权限时对应项显示「未采集」。
- 报告从 100 分起，每个异常扣 30 分、关注扣 10 分、未采集扣 5 分，最低 0 分，连接探测失败直接计 0 分。分差与上一份同为手动或同为定时的报告比较。旧报告加载时按相同规则计算分数。
- 启用每日巡检前可勾选「钉钉巡检日报」，默认关闭。定时报告只推送连接编号、引擎、分数、计数和时间，编号可在巡检页核对。手动巡检不发送。该功能与自动化、数据库告警、同步通知共用机器人及本机限流。
- 每次巡检最多 25 秒。按服务端本地时间调度，服务重启或断开连接后需重新启用。历史保存在 `-sync-state` 路径后附 `.inspection/` 的目录中，保留最近 30 个巡检日期，每天手动和定时各保留最新一份。报告可能含表名，不记录 SQL 原文、慢日志内容、连接地址或密码。

## 权限与数据

**访问地址与 HTTPS**　默认只监听 IPv4 回环 `127.0.0.1` 的 HTTP 端口，校验 Host 必须为 `127.0.0.1` 或 `localhost`、Origin 同源及自定义请求头。要让其他主机通过服务器 IP 访问，设置 `DATADECK_BIND_IP` 为服务器具体的 IPv4 地址（不接受 `0.0.0.0`、域名或通配地址），此时强制启用 HTTPS，只接受 `Host` 等于该 IP 且使用 TLS 的请求，Origin 仍须同源。未提供证书时，首次启动在 `<sync-state>.https-<IP>.pem` 自动生成自签名 ECDSA P-256 证书（权限 0600，有效期 1 年、仅含该 IP、到期后需人工轮换），适合受控内网测试，浏览器会提示不受信任。生产使用请通过 `DATADECK_TLS_FILE` 指向证书与私钥合并在同一文件中的 PEM（权限 0600、普通文件、主机名须包含该 IP、在有效期内）。证书文件权限过宽、过期或 IP 不符时拒绝启动。Compose 在 `DATADECK_BIND_IP` 非空时同时把宿主机端口发布到该地址并在容器内启用 HTTPS；`-container-network` 让容器监听 `0.0.0.0`、健康检查走回环。不要把端口重新映射到其他网卡或在前方加无鉴权的明文反向代理。

**访问边界**　个人模式和团队模式都要求先登录。登录前只有登录页和必要的状态/登录接口；登录后个人模式的 `admin` 拥有全部管理能力，本机其他进程在登录前仍无法直接调用 API。开放 `DATADECK_BIND_IP` 后能访问该地址和端口的人都可到达登录页，请配置防火墙、强密码或受控 VPN，并限制共享浏览器。请勿直接绑定公网地址或发布到 Ingress。

临时连接及一次性密码仅在运行时使用。已保存的资产按上述设置保留。页面刷新后可使用仍在线的连接。两种模式的执行历史都仅保存在当前页面内存中，最多 100 条。个人模式下手动收藏的命令、连接名和偏好明文存放在浏览器 localStorage，切换团队模式不会删除以前的浏览器数据。收藏中请勿包含凭据。导出文件不做脱敏，CSV 对可能被识别为公式的文本加单引号，NULL 输出为空，JSON 保留 null。超出 JavaScript 安全整数范围的整数输出为字符串。

MySQL 和 PostgreSQL 查询通过数据库只读事务执行，内置 SQLite 使用 query_only；ClickHouse 和 SelectDB / Doris 没有只读事务，只依靠单条只读语句检查、连接配置强制只读和数据库侧账号权限，务必使用只读账号：ClickHouse 需限制 `file`、`url`、`remote`、`s3` 等外部表函数，SelectDB / Doris 需限制外部 Catalog、表函数与写入权限。Elasticsearch 仅通过受控的只读 HTTP 命令访问，不提供 SQL 写语句或任意 REST 请求，但仍应使用只读集群账号，并通过索引权限限制可读索引范围。命令检查是保守的关键词过滤，会拒绝正文含分号、部分敏感函数、事务控制、混合读写的 SQL，字符串或注释中的关键词也可能误判。支持常见 SELECT、WITH、SHOW、DESCRIBE、EXPLAIN。执行间不保持固定会话，不支持交互式事务。只读检查无法消除所有函数、扩展或资源消耗风险，权限应由数据库账号、Redis ACL 与 Elasticsearch 角色限制。

MongoDB 工作台仅接受受控的只读命令，解析与拒绝规则见 [mongodb.go](mongodb.go) 和 [mongodb_parse.go](mongodb_parse.go)，不提供写语句或任意 `runCommand`；但 MongoDB 没有只读事务，`$where`、`$function`、`$accumulator` 等服务端脚本及危险聚合阶段会被拦截，仍应使用仅有 `read` 权限的账号，并限制可读库与集合。`find` 会返回文档内容，可能包含敏感数据；执行超时与资源消耗由服务端与账号权限控制。

RabbitMQ 工作台仅接受受控的只读管理查询，完整命令范围见 [rabbitmq.go](rabbitmq.go)，通过 Management HTTP API 读取元数据，不发布消息、不读取队列正文、不修改队列、交换机、绑定或用户。请使用仅具 monitoring 权限的专用账号，Management API 的可见 vhost 由 RabbitMQ 权限控制；启用 TLS 时使用系统根证书验证，暂不支持自定义 CA 或客户端证书。

RocketMQ 工作台仅接受受控的只读管理查询，协议与解析规则见 [rocketmq_protocol.go](rocketmq_protocol.go) 和 [rocketmq.go](rocketmq.go)，不开放任意 remoting 请求，不发送消息、不修改 Topic 或消费位点。消息积压按已提交消费位点估算，不读取消息正文。AccessKey / SecretKey 按资产规则加密保存，TLS 使用系统根证书验证，暂不支持自定义 CA 或客户端证书；本地已在 RocketMQ 5.3.2 无认证环境验证，启用 ACL 或 TLS 的安全集群尚未实测，上线前请先在测试集群核对权限与协议兼容性。

Redis 采用单命令模式，支持引号和转义。可用 PING、INFO、GET、MGET、HGET、SCAN、LRANGE 等，查看完整范围见 [redis.go](redis.go)。遍历键使用 SCAN 和返回的 next_cursor，COUNT 建议低于结果行数限制。未开放 KEYS、FLUSHALL、EVAL、CONFIG 等命令。

Kafka 工作台仅接受受控命令，查看完整范围见 [kafka.go](kafka.go)。只读连接拒绝创建、删除、调分区和修改配置；非生产可写连接仍需逐条核对命令并输入完整连接名，确认凭据绑定连接及命令原文，执行后不能通过工单回滚。`MESSAGES` 会读取消息内容，可能包含敏感数据，导出同样不做脱敏；主题删除、分区调整等操作风险由集群配置和账号权限决定。SASL 密码按资产规则加密保存，TLS 使用系统根证书验证，当前不支持自定义 CA 文件。

Elasticsearch 工作台仅接受受控的只读命令，查看完整范围和解析规则见 [elasticsearch.go](elasticsearch.go)。索引或索引模式只允许字母、数字、点、下划线、星号和连字符，长度 1–256，且不能以 `-` 或 `_` 开头；`SEARCH` 默认只返回匹配索引的前 10 条文档，`LIMIT` 最多 100 条，`_source` 会以 JSON 文本展示并可能包含敏感字段。查询结果在当前页面内可下载，但不提供整表导出、备份、同步或变更能力。Basic 认证密码按资产规则加密保存，TLS 使用系统根证书验证，暂不支持自定义 CA 或客户端证书。

**生产变更需先取得明确授权并准备可执行的回滚方案。** 生产资产只读。非生产工作台的 SQL 写入使用[变更工单](#变更工单)。同步建表和结构比对沿用各自的预览、确认流程。可写 Redis 和 Kafka 连接仍需逐条核对命令，60 秒内输入完整连接名，确认凭据绑定连接及命令原文，执行后不能通过工单回滚。操作前应记录原值或备份、核对影响范围及恢复步骤。写入超时、取消或网络中断时先核实实际状态，避免重复执行。

## 验证与扩展

- `make test` 构建前端并运行 Go 竞态测试和 vet；`access_test.go` 使用旧版遗留的团队账号库验证个人模式只允许 `admin` 登录、成员接口关闭、工单复核需当前密码/审批口令，以及绑定 IP、证书生成/复用/过期/权限校验和 TLS 健康检查。
- `make team-smoke` 单独以 `DATADECK_TEAM_REQUIRED=true` 启动临时实例，通过两个独立浏览器上下文验证管理员授权、只读查询、降级、改密、退出、审计及移动端布局。团队策略测试覆盖接口越权和工单署名，集成测试另覆盖 PostgreSQL 断开重连、修改环境后的失效授权。
- `make integration` 仅使用本地 Docker unix socket。默认使用 OrbStack 和已缓存的 mysql:8.4、postgres:16-alpine、redis:7-alpine。临时容器随机生成测试凭据、仅发布回环端口，验证结束后自动清理。可以用 DATADECK_TEST_DOCKER_CONTEXT 指定其他本地 context。
- `make smoke` 启动临时实例（随机引导密码、独立状态目录），以无头 Edge 通过普通登录页验证个人模式工作台。其余浏览器冒烟测试采用相同约定，测试只操作示例库或隔离临时数据；可设置 BROWSER_PATH 指向其他 Chromium 可执行文件，截图留在 web/test-results/。
- [sources.go](sources.go) 管理连接及元数据（含 ClickHouse Native/HTTP、Kafka SASL/TLS、SelectDB / Doris、Elasticsearch Basic/TLS 与索引模式、MongoDB、RabbitMQ Management API、RocketMQ NameServer 协议），[execute.go](execute.go) 处理 SQL 与写确认，[elasticsearch.go](elasticsearch.go) 实现受控的 Elasticsearch 只读命令和 HTTP 客户端，[mongodb.go](mongodb.go) 与 [mongodb_parse.go](mongodb_parse.go) 实现 MongoDB 只读命令与解析，[rabbitmq.go](rabbitmq.go) 实现 RabbitMQ Management API 只读命令，[rocketmq.go](rocketmq.go) 与 [rocketmq_protocol.go](rocketmq_protocol.go) 实现 RocketMQ 只读管理命令和协议客户端，[export.go](export.go) 处理 SQL 引擎整表导出。[常用命令](web/src/commands.json) 由 Go 测试直接读取，在对应引擎上验证。
- `make changes-smoke` 使用隔离演练库验证高危拦截、工单审批、错口令、执行确认、备份、回滚、工作台跳转、驳回及手机布局。`make integration` 在临时 MySQL、PostgreSQL 上验证执行后按备份恢复。
- `make profiles-smoke` 用临时 PostgreSQL 验证资产录入、批量检测、生产只读保护、重启恢复、导入、移动端和跨页操作。`make integration` 在三个引擎上验证重启重连与暂停规则保持停用。
- `make alerts-smoke` 使用隔离的示例库，关闭页面后验证后台触发和恢复，再检查静默、编辑、启停、跳转、删除、历史和移动端布局。钉钉仅在 Go 测试里模拟回执。
- `make live-smoke` 在独立端口验证真实示例请求和速率、暂停恢复、切换、导出、图表和移动端布局，用浏览器内的固定数据复核三级锁链、耗时排序及权限提示。`make integration` 使用临时实例制造 InnoDB、PostgreSQL 锁等待和 Redis 客户端阻塞，检查脱敏与权限降级。
- `make performance-smoke` 使用独立示例服务验证关页后采样、区间统计、工作台与监控页的计划解析、写语句拦截及移动端布局。长期曲线和容量预算使用合成数据。Go 测试覆盖窗口边界、计数重置、保留期限和重启恢复。`make integration` 在临时 MySQL 和 PostgreSQL 中触发真实死锁并验证计数。
- `make live-postgres-smoke` 用独立服务、无头浏览器和本机 OrbStack 缓存的 PostgreSQL 16 镜像验证真实三级锁链。只在临时容器中准备测试数据、只读监控账号和统计扩展，核对 PID 顺序、空闲持锁者、事务锁角色、慢查询和脱敏结果。
- [live.go](live.go) 负责限频、数值历史与速率计算，[live_sql.go](live_sql.go) 生成展示用 SQL 摘要。各引擎采集逻辑见 [MySQL](live_mysql.go)、[PostgreSQL](live_postgres.go)、[Redis](live_redis.go)、[SQLite](live_sqlite.go)、[ClickHouse](live_clickhouse.go)、[Kafka](live_kafka.go)、[SelectDB / Doris](live_doris.go)、[Elasticsearch](live_elasticsearch.go)、[MongoDB](live_mongodb.go)、[RabbitMQ](live_rabbitmq.go) 和 [RocketMQ](live_rocketmq.go)。
- ClickHouse 集成测试位于 [clickhouse_integration_test.go](clickhouse_integration_test.go)，默认跳过；设置 `DATADECK_TEST_CLICKHOUSE=1` 并指向可创建测试表并自行清理的实例，可用 `DATADECK_TEST_CLICKHOUSE_NATIVE`、`_HTTP`（默认 `127.0.0.1:19000`、`127.0.0.1:18123`）、`_USER`、`_PASSWORD`（默认 `datadeck/datadeck`）和 `_DB`（默认 `dd_demo`）调整，覆盖 Native/HTTP 只读查询、表结构、写入拦截、执行计划、性能与巡检采样，以及到 SQLite `sync_demo` 的全量同步。ClickHouse 源表自动建表的类型映射与拒绝规则由 [ddl_clickhouse_test.go](ddl_clickhouse_test.go) 覆盖。
- Kafka 集成测试位于 [kafka_integration_test.go](kafka_integration_test.go)，默认跳过；设置 `DATADECK_TEST_KAFKA=1` 并指向可创建和删除测试主题的集群，可用 `DATADECK_TEST_KAFKA_BROKER`（默认 `127.0.0.1:19092`）调整。测试自行创建并清理 `dd-it-` 临时主题，覆盖命令解析、只读与写入确认、主题/分区/配置变更、消息抽样、实时快照、巡检和查询员只读权限；命令词法、抽帧截断与告警指标由 [kafka_test.go](kafka_test.go) 覆盖。Kafka 命令实现在 [kafka.go](kafka.go)，实时与巡检采集在 [live_kafka.go](live_kafka.go)。
- SelectDB / Doris 集成测试位于 [doris_integration_test.go](doris_integration_test.go)，默认跳过；设置 `DATADECK_TEST_DORIS=1` 并指向可创建和清理测试库且 FE 已注册可用 BE 的实例，可用 `DATADECK_TEST_DORIS_ADDR`（默认 `127.0.0.1:19030`）、`_USER`（默认 `root`）、`_PASSWORD`（默认空）调整。测试自行创建并清理 `dd_doris_test` 临时库，覆盖只读查询与写入拦截、表结构、整表导出、实时监控、性能采样、巡检、告警指标、定时 SQL 自动化，以及同步/比对/备份/工单排除规则。实时采集在 [live_doris.go](live_doris.go)，巡检在 [inspection_doris.go](inspection_doris.go)。
- Elasticsearch 集成测试位于 [elasticsearch_integration_test.go](elasticsearch_integration_test.go)，默认跳过；设置 `DATADECK_TEST_ES=1` 并指向允许创建和删除测试索引、无认证或已配置测试凭据的实例，可用 `DATADECK_TEST_ES_ADDR`（默认 `127.0.0.1:9200`）、`_USER`、`_PASSWORD` 调整。测试自行创建并清理 `dd_orders`、`dd_logs` 临时索引，覆盖只读命令、数据未变更、表结构字段与系统索引隐藏、实时监控、性能采样、巡检与告警指标；命令解析与只读限制由 [elasticsearch_test.go](elasticsearch_test.go) 覆盖。实时采集在 [live_elasticsearch.go](live_elasticsearch.go)，巡检在 [inspection_elasticsearch.go](inspection_elasticsearch.go)。
- MongoDB 集成测试位于 [mongodb_test.go](mongodb_test.go) 的 `TestMongoIntegration`，默认跳过；设置 `DATADECK_TEST_MONGO_URI` 指向可创建和清理临时库的实例（默认 `mongodb://root:ddpass@127.0.0.1:27017/?authSource=admin`）。测试自行创建并清理 `dd_mongo_test_*` 临时库，覆盖只读命令解析与写入拦截、聚合与字段结构、实时监控、巡检与告警指标；命令解析与安全拒绝规则由同文件单元测试覆盖。实时采集在 [live_mongodb.go](live_mongodb.go)，巡检在 [inspection_mongodb.go](inspection_mongodb.go)。
- RabbitMQ 集成测试位于 [rabbitmq_test.go](rabbitmq_test.go) 的 `TestRabbitIntegration`，默认跳过；指向 Management HTTP API 可达的实例，可用 `DATADECK_TEST_RABBITMQ_URL`（默认 `http://127.0.0.1:15672`）、`DATADECK_TEST_RABBITMQ_USER`（默认 `ddadmin`）、`DATADECK_TEST_RABBITMQ_PASS`（默认 `ddpass`）调整。HTTP 模拟测试覆盖命令解析、只读限制、schema、实时采样与巡检，集成测试覆盖真实 Management API 的只读查询与实时监控；实现见 [rabbitmq.go](rabbitmq.go)、[live_rabbitmq.go](live_rabbitmq.go) 和 [inspection_rabbitmq.go](inspection_rabbitmq.go)。
- RocketMQ 集成测试位于 [rocketmq_test.go](rocketmq_test.go) 的 `TestRocketIntegration`，默认跳过；可用 `DATADECK_TEST_ROCKETMQ_ADDR`（默认 `127.0.0.1:9876`）指向 NameServer。协议编解码、命令解析、只读拒绝与模拟响应由单元测试覆盖；集成测试在本地 RocketMQ 5.3.2 环境验证只读命令、实时监控、巡检与告警指标，启用 ACL/TLS 的安全集群尚未实测。协议与命令实现在 [rocketmq_protocol.go](rocketmq_protocol.go) 和 [rocketmq.go](rocketmq.go)，采集在 [live_rocketmq.go](live_rocketmq.go)，巡检在 [inspection_rocketmq.go](inspection_rocketmq.go)。
- [middleware_guards_test.go](middleware_guards_test.go) 覆盖 MongoDB、RabbitMQ、RocketMQ 的连接配置校验、告警指标映射及同步/比对/备份/自动化/整表导出排除规则。
- `make sync-smoke` 使用独立临时端口和临时任务文件，浏览器验证混选、预览、取消、确认建表、空表检查、全量、增量、定时启停、改计划与删除，包含一次实际的一分钟后台调度。需有本机 Edge 或设置 BROWSER_PATH。集成测试还会从 MySQL 和 PostgreSQL 目标库回读建表结果，验证默认值、数据复制与唯一键冲突回滚。
- `make compare-smoke` 使用独立临时服务验证数据和结构差异、取消和确认、保留目标独有行、明细与修复上限、任务跳转及移动端布局。集成测试覆盖 MySQL 8.4 和 PostgreSQL 16 同引擎与双向跨库修复。
- `make monitor-smoke` 在独立实例中验证实际任务创建、运行、历史和筛选，再通过浏览器测试数据核对进度条、重试倒计时、告警回执和移动端布局。Go 测试还会用内存 SQLite 的实际写入批次与锁冲突验证实时进度、回滚、取消、重试及失败告警。
- `make backup-smoke` 用独立示例库验证指定表归档、下载校验、恢复预览、取消、覆盖与建表、保护备份回滚和计划管理。`make integration` 验证 MySQL 与 PostgreSQL 同引擎恢复，包括时间、高精度数值、二进制、NULL、索引和注释。默认测试以本机模拟 S3 服务验证上传、取回和错误处理。
- `make minio-integration` 是单独的兼容性测试，要求 OrbStack 已缓存 `quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z`。仅对回环地址上的临时桶执行上传、防覆盖和取回校验。当前环境缺少镜像，真实 MinIO 测试尚未跑通。
- `make automation-smoke` 验证任务编辑、阈值、多表校验入口、移动端及关闭页面后的一分钟定时执行。`make changes-smoke` 覆盖预约执行。`make integration` 用临时实例验证 PostgreSQL 主备流复制及断链、MySQL 停止的复制通道。
- `make inspection-smoke` 验证示例库只读巡检、筛选、报告导出、独立历史和计划启停。集成测试另覆盖多种外部引擎的临时实例。
- [backup_archive.go](backup_archive.go) 管理快照和压缩文件，[backup_restore.go](backup_restore.go) 负责恢复确认与回读校验，[backup_service.go](backup_service.go) 管理计划和保留策略，[backup_store.go](backup_store.go) 处理对象存储副本。
- [inspection.go](inspection.go) 管理巡检历史和每日调度，[inspection_checks.go](inspection_checks.go) 定义各引擎检查项与阈值。
- [sync_monitor.go](sync_monitor.go) 管理速率、剩余时间和重试，[sync_progress.go](sync_progress.go) 分类数据库错误，[sync_notify.go](sync_notify.go) 管理回执和投递，[sync_alert.go](sync_alert.go) 实现钉钉机器人客户端。
- [compare_data.go](compare_data.go) 读取快照和分块校验，[schema_diff.go](schema_diff.go) 比对表结构，[compare_repair.go](compare_repair.go) 生成修复计划并验证写入结果，[compare_http.go](compare_http.go) 提供接口。
- [ddl_catalog.go](ddl_catalog.go) 读取源表结构（含 ClickHouse `system.columns`；SelectDB / Doris 不参与自动建表），[ddl_render.go](ddl_render.go) 生成目标方言 SQL，[sync_ddl.go](sync_ddl.go) 处理预览、一次性确认和建表事务。
- [inspection_clickhouse.go](inspection_clickhouse.go)、[inspection_doris.go](inspection_doris.go)、[inspection_elasticsearch.go](inspection_elasticsearch.go)、[inspection_mongodb.go](inspection_mongodb.go)、[inspection_rabbitmq.go](inspection_rabbitmq.go)、[inspection_rocketmq.go](inspection_rocketmq.go) 与 [inspection.go](inspection.go) 定义并调度各外部引擎的巡检项。
- [sync_plan.go](sync_plan.go) 校验库表和字段，[sync_copy.go](sync_copy.go) 读写事务与批处理，[sync_service.go](sync_service.go) 管理任务生命周期、调度和游标持久化，[sync_http.go](sync_http.go) 提供 API。
