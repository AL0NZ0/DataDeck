# DataDeck 部署与回滚

推荐在受控主机上使用 Docker Compose。也可选择 Linux systemd 或隔离的 Kubernetes 命名空间。三种方式只选一种，单实例独占状态目录。本文所有相对路径均以仓库根目录为准。

**访问边界**　服务始终要求登录。默认仅监听回环地址，通过 SSH 本地转发或 `kubectl port-forward` 访问。设置 `DATADECK_BIND_IP` 后直接以 HTTPS 监听指定 IPv4 地址，供受控内网主机访问；该地址和端口对所有可达主机开放登录页，请结合防火墙、强密码或 VPN 使用。Host、Origin 检查不能替代登录鉴权，不要发布到公网、共享内网或 Ingress，不要在前面终止 TLS 后以明文 HTTP 转发。容器和 Pod 中的 localhost 指向所在网络命名空间，请用服务实际可达的数据库地址。生产变更前先明确实例、影响、备份和回滚步骤，取得批准。

**验证范围**　中间件版本在本机 OrbStack 上从干净检出构建镜像，验证了临时 Compose 项目的非 root 用户、只读根文件系统、健康检查、诊断静态资源、个人登录。移除引导密码并重建容器后，原账号可登录。Go 竞态测试另覆盖绑定 IP 的 HTTPS 和证书校验。Kubernetes 模板已离线渲染。以下 Linux 安装、集群发布、远程访问和生产回滚命令未在目标环境执行。

**先升级还是先备份**　升级会要求首次启动时设置 `DATADECK_ADMIN_PASSWORD` 并生成 `<sync-state>.team.sqlite`。升级前先停机备份完整状态目录，记录旧版本号、镜像标签或二进制、Compose 配置、端口和所有环境变量；首次启动完成登录验证后再移除引导密码。

## 平台指标抓取

`GET /metrics` 默认为 404。获批后为服务设置独立的 `DATADECK_METRICS_TOKEN`，建议用 32 字节随机值编码为 64 位十六进制字符串。启动时校验 32 至 256 个字符，非法值会阻止启动。Compose 已透传变量，systemd 从受保护的 EnvironmentFile 读取，Kubernetes 请在私有 overlay 通过 Secret 引用。不要复用登录密码，不要放进 URL 或提交仓库。

[抓取模板](scrape.example.yml)适用于与平台回环地址在同一网络命名空间的采集器，令牌由采集器单独读取仅服务账号可读的凭据文件。跨主机需在平台启用指定 IP 的 HTTPS，采集器使用对应 IP 和端口，设置 `scheme: https` 和 `tls_config.ca_file` 验证证书，并限制来源。登录会话不授予抓取权限，抓取令牌也不能访问管理接口。没有令牌或携带查询参数返回 401。

- `datadeck_ready` 与 `/readyz` 使用同一份 2 秒缓存。`datadeck_issues` 包含当前本地存储异常和运行提示，`datadeck_queries_active`、`datadeck_exports_active` 和对应的 `_limit` 可用于观察并发。
- `datadeck_tasks_available{kind="sync"}` 等于 0 表示本轮读锁繁忙，此时运行数、启用数和待核实数省略。告警繁忙时省略 `datadeck_alert_queue_*` 和 `datadeck_alert_delivery_*`，连接列表繁忙时 `datadeck_pools_available` 为 0 并省略池统计。缺测不能当作 0。
- `datadeck_pending_writes` 只统计结果待核实的写入。`kind` 标签固定为 `sync`、`create`、`schema`、`data`、`restore`、`change`。前四项依赖 `sync` 任务锁，后两项分别依赖 `backup` 和 `change` 任务锁，锁忙时省略对应分类。原 `datadeck_sync_pending_reviews` 与 `kind="sync"` 取值相同，汇总时不要重复计算。
- `datadeck_alert_queue_pending` 含在途和等待补发。`datadeck_alert_queue_rejected_total` 和 `datadeck_workload_rejected_total` 为启动后累计拒绝数。`datadeck_pools_sustained_pressure` 表示连续高占用的池数，连接断开后等待和回收汇总可能下降，这些值按 gauge 暴露。

- `datadeck_alert_delivery_sent_total`、`datadeck_alert_delivery_failed_total`、`datadeck_alert_delivery_unknown_total` 分别累计成功、明确失败和回执未知的通知条数。队列拒绝已计入失败，勿重复相加。`datadeck_alert_delivery_last_success_timestamp_seconds` 仅在本次启动有过成功投递后提供。`datadeck_alert_queue_oldest_seconds` 在队列为空时为 0。
- 建议通过独立于该钉钉机器人的通道监控积压和异常回执。可用 `datadeck_alert_queue_oldest_seconds >= 120` 或 `increase(datadeck_alert_delivery_unknown_total[10m]) > 0`。这两条为查询示例，未在线上部署。

本机已验证临时实例鉴权和指标格式、Prometheus 配置语法及 VictoriaMetrics 离线配置检查，未接入线上采集器。修改或撤销凭据需在获批窗口重启，先记录并暂停活动计划和预约，保留旧配置及状态备份，确认健康、登录与计划后恢复。回退时移除采集任务和服务端变量，按原方式重启并确认 `/metrics` 返回 404。

## 个人模式与团队模式

**个人模式（默认）**　`DATADECK_TEAM_REQUIRED=false` 或留空时启用。首次启动必须注入至少 12 个字符、最多 256 字节的随机 `DATADECK_ADMIN_PASSWORD`，服务创建 `admin` 账号。初始化后移除引导密码并重启，使用 `admin` 登录。成员管理接口关闭，页面显示只读的「操作审计」；其他历史成员账号保留但不可登录。工单复核需重新输入当前登录密码，设置 `DATADECK_CHANGE_APPROVAL_KEY` 时改用审批口令。**遗失管理员密码**时，停服备份整个状态目录，移走并妥善保管 `sync.json.team.sqlite`（脱离该文件会丢失原有成员授权和审计），再按首次启动注入新的引导密码重建 `admin`；资产、任务、备份和工单数据不受影响。

**团队模式**　需要成员管理时在受控环境设置 `DATADECK_TEAM_REQUIRED=true`，首次启动同样注入 `DATADECK_ADMIN_PASSWORD` 创建 `admin`。请使用随机密码，至少 12 个字符，最多 256 字节。初始化完成后移除引导密码，保留强制登录开关和状态卷。以下启用和回退流程仅用于经批准的变更窗口，未在目标环境验证。

1. 记录旧版本、端口、状态路径、周期计划和账号配置，暂停写入计划，核对未完成工单，停机后备份完整状态卷。首次启用时关闭其他人员的访问通道。若曾在共用浏览器运行过旧版免登录模式，请先妥善处理旧收藏和下载数据。
2. 设置 `DATADECK_TEAM_REQUIRED=true`，仅初始化时从受控环境注入 `DATADECK_ADMIN_PASSWORD`。Compose 已透传两个变量，systemd 使用受保护的 EnvironmentFile，Kubernetes 使用私有 overlay 引用已有 Secret。不要把真实密码写入仓库、命令行或日志。
3. 启动时在状态卷创建 `<sync-state>.team.sqlite`（部署默认 `sync.json.team.sqlite`），权限 0600。持久化账号、随机盐、PBKDF2-HMAC-SHA256 密码摘要、授权和审计，不保存会话。SQLite 文件本身未加密，请使用受控存储，停机备份时保留整个目录。
4. 以 `admin` 登录，修改初始密码，创建第二个受控管理员并验证。移除引导密码后保留 `DATADECK_TEAM_REQUIRED=true`，重新创建容器或重启服务，确认未登录时只有登录页、旧会话失效、授权和历史保留。核对观察员无法查询、查询员只能访问指定只读资产，最后恢复必要的访问通道及周期计划。
5. 只要账号库存在，即使移除环境变量仍需登录。已有库不会被引导密码覆盖。启用团队模式且移除引导密码后，状态卷缺失会阻止启动。个人模式在状态卷缺失且无引导密码时同样拒绝启动。若库损坏、权限过宽或管理员全部不可用，应停机检查路径、属主和权限，从同一受控备份恢复。不要删除数据库绕过登录。还原旧备份可能重新启用已停用的账号和旧密码，开放访问前必须复核。
6. 回退旧程序前应关闭成员访问和端口转发，暂停计划，停机备份当前版本完整状态，再恢复旧程序和配置。忽略账号库或单人免登录的旧版程序能够被访问端口的人直接操作，必须保持隔离。程序回退不撤销已提交的业务变更。

## 直接 IP 访问与 HTTPS

默认只监听 IPv4 回环地址的 HTTP 端口（Compose 通过 `-container-network` 在容器内监听 `0.0.0.0` 并仅向宿主机回环发布端口）。需要让其他主机直接通过服务器 IP 访问时：

1. 设置 `DATADECK_BIND_IP` 为服务器上一块网卡的具体 IPv4 地址（例如 `192.168.10.20`），不能是 `0.0.0.0`、广播地址、域名或通配地址。指定后强制使用 HTTPS，并只接受 `Host` 为该 IP、启用 TLS 且 Origin 同源的请求；明文 HTTP 和用 `localhost` 访问都会被拒绝。
2. 证书由 `DATADECK_TLS_FILE` 指定为 PEM 文件（证书链与私钥合并在同一个普通文件，权限 0600，须覆盖该 IP、在有效期内）。未设置时，服务首次启动在状态文件旁自动生成 `<sync-state>.https-<IP>.pem`（权限 0600，ECDSA P-256 自签，有效期 1 年，仅含该 IP）。自动证书适合受控内网验证，客户端浏览器需手工信任或确认例外；到期、IP 变化或权限过宽时服务拒绝启动，需停服后删除旧文件重新生成，或改用受信证书。
3. 需要在防火墙和云安全组中只允许受控管理网段访问该端口。不要重新映射到其他网卡，也不要在前方配置无鉴权的明文反向代理。登录 Cookie 在该模式下自动带 `Secure` 标记，必须使用 HTTPS 访问。
4. 健康检查要使用相同环境变量和 `-sync-state`：执行 `datadeck -healthcheck [-port N] -sync-state <同一路径>`，Compose 加 `-container-network`。HTTP 回环模式只检查 `http://127.0.0.1:<端口>/healthz`；指定 `DATADECK_BIND_IP` 后会校验对应证书并请求 `https://<BIND_IP>:<端口>/healthz`，需要读取证书文件的权限。

`-healthcheck` 用于存活检查，`-readycheck` 用于就绪检查，两者使用相同的端口、网络模式、TLS 和状态参数。就绪探针 `GET /readyz` 返回 204 或 503，不输出细节。它检查本机状态目录访问权限、两个 SQLite 文件的权限和身份以及关键表读取。结果缓存 2 秒，外部数据库宕机不会阻止平台排障。磁盘余量及实际写入故障需结合主机监控和管理员首页检查。Kubernetes 模板仅将 readiness 切至 `-readycheck`。程序回退时一并还原旧探针参数，避免旧版本无法识别。以下部署变更未在目标环境执行。

## Docker Compose

安装 Docker Engine 和支持 `--wait` 的 Compose 插件。本机已验证 Compose v5。检查 Docker context 指向预期本机后执行。示例用固定项目名保持卷名稳定，macOS OrbStack 可在每条 docker 命令上加 `--context orbstack`。

```sh
docker context show
# 仅首次使用。保留现有 .env
test -e .env || (umask 077 && cp .env.example .env)
# 在 .env 中设置 DATADECK_ADMIN_PASSWORD，首次初始化成功后清空
docker compose -p datadeck config --quiet
docker compose -p datadeck up -d --build --wait
docker compose -p datadeck ps
docker compose -p datadeck exec -T datadeck datadeck -healthcheck -container-network -sync-state /data/sync.json
docker compose -p datadeck exec -T datadeck datadeck -readycheck -container-network -sync-state /data/sync.json
```

打开 [本机工作台](http://127.0.0.1:7788)，以 `admin` 和初始引导密码登录。默认只发布到宿主机回环，`DATADECK_PORT` 控制宿主机端口。如 7788 已被本地开发进程占用，改为其他空闲的非特权端口；容器内部端口固定为 7788，容器内健康检查始终检查内部 7788，不随 `DATADECK_PORT` 变化。Compose 显式开启 `-container-network` 供端口转发，容器网络内其他进程也能访问，不要把不可信容器接入此网络。直接运行二进制和 Kubernetes 模板都保留回环监听。

- **直接 IP**　在 `.env` 设置 `DATADECK_BIND_IP=<宿主机 IPv4>` 后，Compose 将 `${DATADECK_BIND_IP}:${DATADECK_PORT:-7788}` 发布到容器 7788，并在容器内启用 HTTPS。浏览器访问 `https://<宿主机 IP>:<端口>`。自动证书保存在持久卷 `/data/sync.json.https-<宿主机 IP>.pem`。`DATADECK_TLS_FILE` 是**容器内**路径，需要自行只读挂载证书文件且保持 0600、属主 10001；自签证书下容器健康检查使用 `-container-network` 走回环并信任该证书。
- 默认 `DATADECK_IMAGE=datadeck:local`，部署时建议指定版本标签，例如把 `DATADECK_IMAGE` 改为 `datadeck:<本次短提交号>` 后再构建，保留旧镜像和对应代码。仓库不自动发布镜像。
- `TZ` 默认 `Asia/Shanghai`，影响定时任务。可用 `NPM_REGISTRY`、`GOPROXY` 覆盖构建源，勿在构建参数中放凭据。若默认 Go 代理返回无效压缩包（`zip: not a valid zip file`），可在构建环境中设置 `GOPROXY=https://goproxy.cn` 后重建。本机已用此构建参数通过 `go mod verify` 和镜像构建，保留 `go.sum` 校验。
- `.env` 可选配置[钉钉告警](../README.md#钉钉失败告警)和[对象存储](../README.md#归档保管与-s3--minio)。未使用的整组变量留空。配置可被有 Docker 权限的用户读取，避免在日志中打印环境或展开后的 Compose 配置。
- 数据保存在命名卷 `datadeck_state`，挂载到 `/data`。默认 UID/GID 均为 10001，镜像根文件系统只读。停止可用 `docker compose -p datadeck down`，不要附加删除卷的参数。更换项目名会选用另一份卷。

默认 Linux 单机还可选用[Compose 离线状态备份](STATE_BACKUP.md#docker-compose-单机)。仅在获批的停机窗口启用。该工具会按完整容器 ID 停止和恢复原实例，依赖 Docker 套接字权限。未在部署主机验证。回退时先停用备份定时器，等待维护任务结束并核实原实例健康，保留快照。

升级前暂停任务、停止服务并备份卷。回滚时恢复旧提交对应的 Compose 配置和镜像标签，执行 `docker compose -p datadeck up -d --no-build --pull never --wait`。如果旧程序不兼容当前数据，先在停机状态恢复升级前的整份卷。不要对共享目录并发运行新旧版本。回退到不支持登录的旧版前必须关闭端口发布、清除 `DATADECK_BIND_IP` 并保持隔离，仅通过 SSH 隧道按旧流程访问。

## Linux systemd

可选的[定时状态备份与隔离演练](STATE_BACKUP.md)支持默认 Compose 单机（Linux 本机 rootful Docker、默认数据目录及 `datadeck_state` 命名卷）和下述原生 systemd 单机布局。两者各有独立单元和快照目录。定时器默认关闭，每次会停服复制。启用前须确认维护窗口和回退方式。

适用于支持 DynamicUser 和 StateDirectory 的 systemd 主机。使用目标架构和兼容 glibc 的 Linux 构建机，准备 Go、GCC、make、Node 和 npm。macOS 二进制不可直接复制到 Linux。以下为未在目标机执行的首次安装示例。升级时先停止服务并保留旧二进制、单元、配置和状态目录。

```sh
make test build
sudo install -m 0755 datadeck /usr/local/bin/datadeck
sudo install -m 0644 deploy/systemd/datadeck.service /etc/systemd/system/datadeck.service
sudo install -d -m 0700 /etc/datadeck
# 创建 root 所有、0600 的 /etc/datadeck/datadeck.env，首次启动写入 DATADECK_ADMIN_PASSWORD
sudo systemctl daemon-reload
sudo systemctl enable --now datadeck.service
sudo journalctl -u datadeck -n 30 --no-pager
```

服务以动态用户运行，写入 `/var/lib/datadeck`，状态默认路径 `/var/lib/datadeck/sync.json`。仅将所需的 `TZ`、`DATADECK_S3_*`、`DATADECK_DINGTALK_*`、`DATADECK_TEAM_REQUIRED`、首次启动时的 `DATADECK_ADMIN_PASSWORD`、`DATADECK_CHANGE_APPROVAL_KEY`、`DATADECK_BIND_IP`、`DATADECK_TLS_FILE` 放在 root 拥有、0600 的 `/etc/datadeck/datadeck.env`。Compose 的镜像、端口变量不适用。首次登录验证后从该文件移除 `DATADECK_ADMIN_PASSWORD` 并执行 `sudo systemctl restart datadeck.service`。

启用 `DATADECK_BIND_IP` 时同时放行防火墙对应端口，并确保 `DATADECK_TLS_FILE`（若设置）为服务可读的 0600 普通文件；自动证书写入 `/var/lib/datadeck/sync.json.https-<IP>.pem`。HTTP 回环模式下可直接执行 `/usr/local/bin/datadeck -healthcheck -sync-state /var/lib/datadeck/sync.json` 检查本机；HTTPS 模式下需以服务用户身份（`systemctl show -p User datadeck` 查询动态用户名，或临时在单元中执行）携带相同的环境变量和 `-sync-state`、`-port` 运行。异机使用 SSH 本地转发，例如 `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 <已授权的主机别名>`。

回滚时停止单元，换回已保留的二进制、配置和单元，按需还原数据，重新加载 systemd 后启动并复查健康状态。回退到不支持登录的旧版前先移除 `DATADECK_BIND_IP` 并关闭对外端口，避免免登录开放。首次安装撤销可用 `sudo systemctl disable --now datadeck.service`，保留数据便于恢复。

## Kubernetes

模板为 1 个 Deployment 和 1 个独立 PVC。只运行 1 个副本并采用 Recreate 更新，不提供 Service、NodePort 或 Ingress。Pod 未挂载服务账号令牌。应用仅监听 Pod 回环，通过 exec 探针执行健康检查，探针显式使用 `-sync-state /data/sync.json` 与服务参数一致。限制对该命名空间的 pods/portforward 和 pods/exec 权限。进入此 Pod 或能对它进行端口转发的人员均有能力访问平台。`DATADECK_BIND_IP` 专为固定地址的裸机或虚拟机设计，Pod IP 会变化，不建议在 Kubernetes 中启用；继续通过 `kubectl port-forward --address 127.0.0.1 deployment/datadeck 7788:7788` 和 SSH 访问。

1. 使用目标集群支持的架构构建镜像，经审批发布到自己的镜像仓库。模板中的 `datadeck:local` 是占位镜像，集群不会自动取得本机镜像。
2. 在集群私有配置仓库或忽略的 `deploy/local/` 中创建独立的 Kustomize overlay，使用 `../kubernetes` 作资源目录，替换镜像名和不可变标签或摘要。选择已存在的专用命名空间。确认默认 StorageClass 可用、支持 fsGroup 10001，按备份规模调整 20 GiB 容量、CPU、内存与临时空间。
3. 首次启动前通过已有 Secret 为容器注入 `DATADECK_ADMIN_PASSWORD`（至少 12 个字符）。个人模式无需其他变量；团队模式同时注入 `DATADECK_TEAM_REQUIRED=true`。不要提交明文 Secret。完成首次登录后从 Secret 移除引导密码并滚动重建 Pod；已有 `/data/sync.json.team.sqlite` 时无需引导密码也能登录。
4. 先检查渲染结果。以下第一条仅渲染基础模板，已离线验证。后续命令为未执行的模板，要求显式指定目标 context 和 namespace。确认变更方案和回滚方案后才可执行写入。

```sh
kubectl --context datadeck-offline --kubeconfig /dev/null kustomize deploy/kubernetes
: "${KUBE_CONTEXT:?set target context}" "${NAMESPACE:?set target namespace}"
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" kustomize deploy/local
# 仅审批后执行
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" apply -k deploy/local
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" rollout status deployment/datadeck
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" port-forward --address 127.0.0.1 deployment/datadeck 7788:7788
```

5. 打开 `http://127.0.0.1:7788` 并登录。升级后若状态卷中没有 `sync.json.team.sqlite` 且 Secret 未提供引导密码，Pod 会启动失败，需停机核对 PVC 和 Secret。

回滚时先暂停同步和备份计划。无状态格式变化时，重新应用审批过的旧版 overlay，或经确认执行 `kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" rollout undo deployment/datadeck --to-revision="$REVISION"`。回滚 Deployment 不会还原 Secret 或 PVC。需还原数据时先按审批停止写入并确保 Pod 已退出，再恢复快照。回退到免登录旧版前停止 port-forward 并限制进入 Pod 和 exec 的权限。首次部署撤销时保留 PVC，避免直接删除整套清单。

## 数据和验收

状态根目录下的 `sync.json` 是任务、游标和每轮保护备份编号，`sync.json.writes.json` 是建表和比对修复记录，`sync.json.team.sqlite` 是账号、授权与审计库，`sync.json.inspection/` 是巡检报告，`sync.json.alerts.json` 是监控规则、静默期限及事件，`backups/` 含归档、清单与恢复记录 `restores.json`，`sync.json.https-<IP>.pem` 是自动生成的 HTTPS 自签证书与私钥。停机备份时一起保留整个状态目录。`team.sqlite` 和自动证书均为 0600；归档未加密，使用受控加密盘。开发模式默认路径与部署不同，迁移时需按 [README](../README.md) 核对原路径和权限。

- **写入保护与恢复记录**　旧版本无法识别新的跨任务保护、保护备份关联及独立恢复、建表与修复记录。升级、回退前暂停相关任务，核实所有待处理结果并备份整个状态目录。参见[回退注意事项](STATE_BACKUP.md#升级与回退注意事项)。对象存储上传现在携带 SHA-256，旧网关若拒绝此校验头会保留本地归档并提示失败，先在隔离桶验证。
- **账号库**　`sync.json.team.sqlite` 首次启动时创建；文件缺失且未提供 `DATADECK_ADMIN_PASSWORD` 会拒绝启动，提供引导密码则以新 `admin` 重建，原有成员和审计不会迁移。不要与错误的密钥或证书混用备份；恢复备份后核对 `admin` 能否登录及各成员状态。旧版程序忽略该文件，回退到单人免登录版本前必须隔离访问。
- **HTTPS 证书**　自动证书 `sync.json.https-<IP>.pem` 同时保存私钥和自签证书，迁移到新 IP 后需重新生成；文件损坏、权限过宽或过期会阻止启动。删除后重启会重新生成自签证书，浏览器信任需重新确认。使用 `DATADECK_TLS_FILE` 时证书不在状态目录内，需单独随配置安全备份和轮换。
- **资产影响预览**　未修改资产持久化格式。升级时刷新旧页面，管理脚本在受影响的编辑或删除前需调用[影响预览](../README.md#数据源与资产)。回退前确认无未决编辑，保存状态并记录相关任务、连接和成员授权。旧版缺少此确认，回退程序不能撤销已经保存的修改。
- **数据源资产**　[数据源资产](../README.md#数据源与资产)在首次保存时创建 `sync.json.profiles.json` 和 `sync.json.profiles.key`，沿用同一持久卷。两份文件必须成对备份和恢复，密钥需为服务账号可读的 0600 普通文件。文件损坏、密钥丢失或不匹配时服务会拒绝启动，停机后从同一份受控备份恢复，不能用新密钥覆盖。当前版本允许 Kafka SASL、Elasticsearch、MongoDB、RabbitMQ 和 RocketMQ 资产只保存账号。旧版（含 `6af57a0`）会拒绝加载此类记录，可能导致启动失败。降级前在当前版本补齐并加密保存凭据，或停机后恢复升级前成对的资产文件和密钥。恢复前备份当前状态，核对升级后的资产变动，避免丢失新增配置。恢复备份前核对已配置的重连目标和告警开关，必要时在隔离网络内启动核对。目标主机升级及回滚未验证。
- **自动化运维**　[自动化运维](../README.md#自动化运维)沿用原状态卷，首次保存后创建 `sync.json.automation.json` 和 `sync.json.automation.key`。任务和密钥均需为服务账号持有的 0600 普通文件，停机后成对备份到受控存储。密钥丢失、不匹配或文件损坏时服务拒绝启动，保留现场并从同一备份恢复两份文件。无需新增端口。巡检日报和检查通知默认关闭，复用现有钉钉配置。核对服务端时区后用演示库手动验证计划，重启后应保留任务和摘要且计划暂停。
- **同步待核实**　升级会识别旧版中断和提交、回滚状态未知的任务。回退前保留完整状态副本并单独记录未核实任务，旧版不识别核实记录，重写文件可能丢失记录。在人工核实完成前禁止重跑或开启定时。
- **计划与工单**　升级和回退前暂停计划、撤销待执行预约、确认没有正在执行的工单，再停机备份完整状态。旧版本不调度自动化任务，也不识别已预约工单。回退时保留任务文件和密钥，按原流程切换版本，核对工单、备份和业务数据。不得用恢复旧状态替代数据库回滚。上述版本切换未在目标主机验证。
- **变更工单**　[变更工单](../README.md#变更工单)首次提交后会新增 0600 的 `sync.json.changes.json`。保留最近 500 张工单，MySQL、PostgreSQL 和 SQLite 工单执行和回滚在 `backups/` 中创建整表保护备份，需预留磁盘空间。ClickHouse、Doris 非生产直写工单没有自动备份或回滚，状态不明时先对账，禁止直接重试。可从受控环境变量注入 `DATADECK_CHANGE_APPROVAL_KEY`，Compose 已支持同名变量；未设置时团队模式要求另一名管理员账号，个人模式复核时重新输入当前登录密码。不要把口令写入仓库或命令行。该口令不能代替登录、外部审批或数据库只读账号。
- **只读与生产保护**　升级前核对生产标签、同目标的其他资产及写入计划，暂停计划并停机备份整个状态目录。升级后旧生产资产强制只读，工作台不能直接提交 SQL 写操作。重启会使未执行的工单失效，执行中断时先对账。若要回退程序，先停机保留当前工单文件和保护备份，检查旧资产配置是否仍含生产写授权，在数据库侧限制权限后再切回旧版本。旧版本忽略工单且可能恢复原直接写入能力。切换程序版本不会还原业务库数据，业务回滚须另行审批。目标环境升级和回滚未验证。
- **性能分析**　[性能分析](../README.md#性能分析)在原状态目录创建 `sync.json.performance.sqlite`，无需新增挂载或端口。服务账号须能写目录和历史文件，文件权限设为 0600。历史库无法打开或权限过宽会阻止启动。历史包含脱敏摘要和采样开关，停机时随状态卷备份。升级后检查磁盘空间、采样开关和最近一次采样，连接重建后匹配的记录会继续采集。旧版程序忽略该文件，回退后停止采集，保留文件供再次升级。目标环境升级和回滚未验证。
- **中间件升级**　连接注册、监控、巡检、引擎诊断和告警仍在同一个进程，不需要新增端口、卷或数据库。静态资源与引擎能力随二进制一起更新，升级后重新加载浏览器页面。Kafka 管理操作若在升级时中断，先核对实际分区、配置和 Topic 状态。程序回退无法撤销扩分区或找回已删除的消息。
- **告警中心**　[告警中心](../README.md#告警中心)复用现有钉钉环境变量和状态卷，无需额外端口。更新前记录哪些规则已启用，再暂停规则、停机备份。服务重启后检查机器人配置和已恢复的规则，按需重连并启用其余规则，核实最近采样时间和回执。没有规则时不会自动监控。升级前单独备份 `sync.json.alerts.json`。处置记录与未恢复告警作为可选字段随文件保存，旧文件首次加载会重新计时。切回不支持这些字段的版本会丢失处置和触发状态，可能重复推送。停机保存新版文件，回退至旧程序和相应旧文件后，先核对恢复开关及重复提醒，再启用通知。旧版（含 `bc6cb70`）无法加载新增的对象级指标，可能导致启动失败。降级前先暂停规则，保留当前状态备份，删除新版独有规则或停机后恢复升级前的告警文件。若恢复旧文件，先核对资产重连、自动恢复和通知设置，避免恢复已停用的规则。生产推送和生产回滚未实测。

`GET /healthz` 返回 HTTP 204 仅表示平台 HTTP/S 进程可响应（HTTPS 模式下需完成 TLS 握手并携带正确 Host）。部署后检查首页、登录、数据卷权限、历史任务和备份清单，用演示库试验一次备份及恢复。重启后核对自动连接的资产，按需恢复临时连接并检查调度状态。恢复旧状态可能回退游标，先核对真实目标库再启用调度。程序回滚无法撤销已提交到外部数据库的写入。
