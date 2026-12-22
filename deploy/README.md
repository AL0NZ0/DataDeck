# DataDeck 部署与回滚

推荐在受控主机上使用 Docker Compose。也可选择 Linux systemd 或隔离的 Kubernetes 命名空间。三种方式只选一种，单实例独占状态目录。本文所有相对路径均以仓库根目录为准。

**访问边界**　默认单人模式下，能够访问 HTTP 服务的进程可以调用管理接口。多人使用前应先启用团队登录，仍须保护主机、浏览器和 SSH 转发权限。Host、Origin 检查不能替代鉴权。不要发布到公网、共享内网或 Ingress。容器和 Pod 中的 localhost 指向所在网络命名空间，请用服务实际可达的数据库地址。生产变更前先明确实例、影响、备份和回滚步骤，取得批准。

**验证范围**　已在本机 OrbStack 用空配置验证 Compose 构建、非 root 运行、健康检查、浏览器操作以及重建容器后保留备份和巡检历史。systemd 通过 `systemd-analyze verify`。Kubernetes 通过本地 Kustomize 渲染与 Kubernetes 1.31 严格 schema 检查。以下 Linux 安装、集群发布、远程访问和生产回滚命令未在目标环境执行。

## 团队模式

默认关闭，服务继续绑定回环地址，容器仍仅发布宿主机回环端口。团队访问使用独立浏览器和受控的 SSH 本地转发，禁止在明文网络上开放 HTTP。以下启用和回退流程仅用于经批准的变更窗口，未在目标环境验证。

1. 记录旧版本、端口、状态路径、周期计划和账号配置，暂停写入计划，核对未完成工单，停机后备份完整状态卷。首次启用时关闭其他人员的访问通道。若曾在共用浏览器运行单人模式，请先妥善处理旧收藏和下载数据。
2. 设置 `DATADECK_TEAM_REQUIRED=true`，仅初始化时从受控环境注入 `DATADECK_ADMIN_PASSWORD`。Compose 已透传两个变量，systemd 使用受保护的 EnvironmentFile，Kubernetes 使用私有 overlay 引用已有 Secret。不要把真实密码写入仓库、命令行或日志。
3. 启动时在既有状态卷创建 `<sync-state>.team.sqlite`（部署默认 `sync.json.team.sqlite`），权限 0600。持久化账号、随机盐、PBKDF2-HMAC-SHA256 密码摘要、授权和审计，不保存会话。SQLite 文件本身未加密，请使用受控存储，停机备份时保留整个目录。
4. 以 `admin` 登录，修改初始密码，创建第二个受控管理员并验证。移除引导密码后保留 `DATADECK_TEAM_REQUIRED=true`，重新创建容器或重启服务，确认未登录时只有登录页、旧会话失效、授权和历史保留。核对观察员无法查询、查询员只能访问指定只读资产，最后恢复必要的访问通道及周期计划。
5. 只要账号库存在，即使移除环境变量仍需登录。已有库不会被引导密码覆盖。启用强制登录且移除引导密码后，状态卷缺失会阻止启动。若库损坏、权限过宽或管理员全部不可用，应停机检查路径、属主和权限，从同一受控备份恢复。不要删除数据库绕过登录。还原旧备份可能重新启用已停用的账号和旧密码，开放访问前必须复核。
6. 回退旧程序前应关闭成员访问和端口转发，暂停计划，停机备份当前版本完整状态，再恢复旧程序和配置。旧版忽略团队账号库，能够访问端口的人将恢复完整免登录权限，必须保持隔离。程序回退不撤销已提交的业务变更。

## Docker Compose

安装 Docker Engine 和支持 `--wait` 的 Compose 插件。本机已验证 Compose v5。检查 Docker context 指向预期本机后执行。示例用固定项目名保持卷名稳定，macOS OrbStack 可在每条 docker 命令上加 `--context orbstack`。

```sh
docker context show
# 仅首次使用。保留现有 .env
test -e .env || (umask 077 && cp .env.example .env)
docker compose -p datadeck config --quiet
docker compose -p datadeck up -d --build --wait
docker compose -p datadeck ps
docker compose -p datadeck exec -T datadeck datadeck -healthcheck
```

打开 [本机工作台](http://127.0.0.1:7788)。默认只发布到宿主机回环，`DATADECK_PORT` 控制宿主机端口。如 7788 已被本地开发进程占用，改为其他空闲的非特权端口。容器内部固定 7788。Compose 显式开启 `-container-network` 供端口转发，容器网络内其他进程也能访问，不要把不可信容器接入此网络。直接运行二进制和 Kubernetes 模板都保留回环监听。

- 默认 `DATADECK_IMAGE=datadeck:local`，部署时建议指定版本标签，例如把 `DATADECK_IMAGE` 改为 `datadeck:<本次短提交号>` 后再构建，保留旧镜像和对应代码。仓库不自动发布镜像。
- `TZ` 默认 `Asia/Shanghai`，影响定时任务。可用 `NPM_REGISTRY`、`GOPROXY` 覆盖构建源，勿在构建参数中放凭据。
- `.env` 可选配置[钉钉告警](../README.md#钉钉失败告警)和[对象存储](../README.md#归档保管与-s3--minio)。未使用的整组变量留空。配置可被有 Docker 权限的用户读取，避免在日志中打印环境或展开后的 Compose 配置。
- 数据保存在命名卷 `datadeck_state`，挂载到 `/data`。默认 UID/GID 均为 10001，镜像根文件系统只读。停止可用 `docker compose -p datadeck down`，不要附加删除卷的参数。更换项目名会选用另一份卷。

升级前暂停任务、停止服务并备份卷。回滚时恢复旧提交对应的 Compose 配置和镜像标签，执行 `docker compose -p datadeck up -d --no-build --pull never --wait`。如果旧程序不兼容当前数据，先在停机状态恢复升级前的整份卷。不要对共享目录并发运行新旧版本。

## Linux systemd

适用于支持 DynamicUser 和 StateDirectory 的 systemd 主机。使用目标架构和兼容 glibc 的 Linux 构建机，准备 Go、GCC、make、Node 和 npm。macOS 二进制不可直接复制到 Linux。以下为未在目标机执行的首次安装示例。升级时先停止服务并保留旧二进制、单元、配置和状态目录。

```sh
make test build
sudo install -m 0755 datadeck /usr/local/bin/datadeck
sudo install -m 0644 deploy/systemd/datadeck.service /etc/systemd/system/datadeck.service
sudo systemctl daemon-reload
sudo systemctl enable --now datadeck.service
/usr/local/bin/datadeck -healthcheck
```

服务以动态用户运行，写入 `/var/lib/datadeck`。需要外部配置时仅将所需的 `TZ`、`DATADECK_S3_*`、`DATADECK_DINGTALK_*`、`DATADECK_TEAM_REQUIRED`、首次启用时的 `DATADECK_ADMIN_PASSWORD`、`DATADECK_CHANGE_APPROVAL_KEY` 放在 root 拥有、0600 的 `/etc/datadeck/datadeck.env`。Compose 的镜像、端口变量不适用。异机使用 SSH 本地转发，例如 `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 <已授权的主机别名>`。

回滚时停止单元，换回已保留的二进制、配置和单元，按需还原数据，重新加载 systemd 后启动并复查健康状态。首次安装撤销可用 `sudo systemctl disable --now datadeck.service`，保留数据便于恢复。

## Kubernetes

模板为 1 个 Deployment 和 1 个独立 PVC。只运行 1 个副本并采用 Recreate 更新，不提供 Service、NodePort 或 Ingress。Pod 未挂载服务账号令牌。应用仅监听 Pod 回环，通过 exec 探针执行健康检查。限制对该命名空间的 pods/portforward 和 pods/exec 权限。进入此 Pod 或能对它进行端口转发的人员均有能力访问平台。

1. 使用目标集群支持的架构构建镜像，经审批发布到自己的镜像仓库。模板中的 `datadeck:local` 是占位镜像，集群不会自动取得本机镜像。
2. 在集群私有配置仓库或忽略的 `deploy/local/` 中创建独立的 Kustomize overlay，使用 `../kubernetes` 作资源目录，替换镜像名和不可变标签或摘要。选择已存在的专用命名空间。确认默认 StorageClass 可用、支持 fsGroup 10001，按备份规模调整 20 GiB 容量、CPU、内存与临时空间。可在 overlay 中引用已有 Secret，不要提交明文。
3. 先检查渲染结果。以下第一条仅渲染基础模板，已离线验证。后续命令为未执行的模板，要求显式指定目标 context 和 namespace。确认变更方案和回滚方案后才可执行写入。

```sh
kubectl --context datadeck-offline --kubeconfig /dev/null kustomize deploy/kubernetes
: "${KUBE_CONTEXT:?set target context}" "${NAMESPACE:?set target namespace}"
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" kustomize deploy/local
# 仅审批后执行
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" apply -k deploy/local
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" rollout status deployment/datadeck
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" port-forward --address 127.0.0.1 deployment/datadeck 7788:7788
```

回滚时先暂停同步和备份计划。无状态格式变化时，重新应用审批过的旧版 overlay，或经确认执行 `kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" rollout undo deployment/datadeck --to-revision="$REVISION"`。回滚 Deployment 不会还原 Secret 或 PVC。需还原数据时先按审批停止写入并确保 Pod 已退出，再恢复快照。首次部署撤销时保留 PVC，避免直接删除整套清单。

## 数据和验收

状态根目录下的 `sync.json` 是任务及游标，`sync.json.inspection/` 是巡检报告，`sync.json.alerts.json` 是监控规则、静默期限及事件，`backups/` 含归档与清单。停机备份时一起保留。归档未加密，使用受控加密盘。开发模式默认路径与部署不同，迁移时需按 [README](../README.md) 核对原路径和权限。

[数据源资产](../README.md#数据源与资产)在首次保存时创建 `sync.json.profiles.json` 和 `sync.json.profiles.key`，沿用同一持久卷。两份文件必须成对备份和恢复，密钥需为服务账号可读的 0600 普通文件。文件损坏、密钥丢失或不匹配时服务会拒绝启动，停机后从同一份受控备份恢复，不能用新密钥覆盖。旧版程序忽略这两个文件，回退后资产重连和告警恢复会停用，保留文件供再次升级。恢复备份前核对已配置的重连目标和告警开关，必要时在隔离网络内启动核对。目标主机升级及回滚未验证。

[自动化运维](../README.md#自动化运维)沿用原状态卷，首次保存后创建 `sync.json.automation.json` 和 `sync.json.automation.key`。任务和密钥均需为服务账号持有的 0600 普通文件，停机后成对备份到受控存储。密钥丢失、不匹配或文件损坏时服务拒绝启动，保留现场并从同一备份恢复两份文件。无需新增端口。巡检日报和检查通知默认关闭，复用现有钉钉配置。核对服务端时区后用演示库手动验证计划，重启后应保留任务和摘要且计划暂停。

升级和回退前暂停计划、撤销待执行预约、确认没有正在执行的工单，再停机备份完整状态。上一版不调度自动化任务，也不识别已预约工单。回退时保留任务文件和密钥，按原流程切换版本，核对工单、备份和业务数据。不得用恢复旧状态替代数据库回滚。上述版本切换未在目标主机验证。

[变更工单](../README.md#变更工单)首次提交后会新增 0600 的 `sync.json.changes.json`。保留最近 500 张工单，工单执行和回滚都会在 `backups/` 中创建整表保护备份，需预留磁盘空间。可从受控环境变量注入 `DATADECK_CHANGE_APPROVAL_KEY`，Compose 已支持同名变量，留空时审批仍检查申请人与审批人不同、审批意见非空，团队模式绑定登录账号。不要把口令写入仓库或命令行。该口令不能代替登录、外部审批或数据库只读账号。

升级前核对生产标签、同目标的其他资产及写入计划，暂停计划并停机备份整个状态目录。升级后旧生产资产强制只读，工作台不能直接提交 SQL 写操作。重启会使未执行的工单失效，执行中断时先对账。若要回退程序，先停机保留当前工单文件和保护备份，检查旧资产配置是否仍含生产写授权，在数据库侧限制权限后再切回旧版本。旧版本忽略工单且可能恢复原直接写入能力。切换程序版本不会还原业务库数据，业务回滚须另行审批。目标环境升级和回滚未验证。

[性能分析](../README.md#性能分析)在原状态目录创建 `sync.json.performance.sqlite`，无需新增挂载或端口。服务账号须能写目录和历史文件，文件权限设为 0600。历史库无法打开或权限过宽会阻止启动。历史包含脱敏摘要和采样开关，停机时随状态卷备份。升级后检查磁盘空间、采样开关和最近一次采样，连接重建后匹配的记录会继续采集。旧版程序忽略该文件，回退后停止采集，保留文件供再次升级。目标环境升级和回滚未验证。

[告警中心](../README.md#告警中心)复用现有钉钉环境变量和状态卷，无需额外端口。更新前记录哪些规则已启用，再暂停规则、停机备份。服务重启后检查机器人配置和已恢复的规则，按需重连并启用其余规则，核实最近采样时间和回执。没有规则时不会自动监控。回退到旧版本后旧程序忽略告警文件，数据库告警会停止，保留文件供再次升级使用。生产推送和生产回滚未实测。

`GET /healthz` 返回 HTTP 204 仅表示平台 HTTP 进程可响应。部署后检查首页、数据卷权限、历史任务和备份清单，用演示库试验一次备份及恢复。重启后核对自动连接的资产，按需恢复临时连接并检查调度状态。恢复旧状态可能回退游标，先核对真实目标库再启用调度。程序回滚无法撤销已提交到外部数据库的写入。
