# DataDeck 部署与回滚

推荐在单人可信主机上使用 Docker Compose。也可选择 Linux systemd 或隔离的 Kubernetes 命名空间。三种方式只选一种，单实例独占状态目录。本文所有相对路径均以仓库根目录为准。

**访问边界**　应用没有登录、租户隔离或操作员身份认证。能够访问 HTTP 服务的进程可以调用管理接口。Host、Origin 检查不能替代鉴权。不要发布到公网、共享内网或 Ingress。容器和 Pod 中的 localhost 指向所在网络命名空间，请用服务实际可达的数据库地址。生产变更前先明确实例、影响、备份和回滚步骤，取得批准。

**验证范围**　已在本机 OrbStack 用空配置验证 Compose 构建、非 root 运行、健康检查、浏览器操作以及重建容器后保留备份和巡检历史。systemd 通过 `systemd-analyze verify`。Kubernetes 通过本地 Kustomize 渲染与 Kubernetes 1.31 严格 schema 检查。以下 Linux 安装、集群发布、远程访问和生产回滚命令未在目标环境执行。

## 目标主机一键脚本

`deploy/host.sh` 封装了 Linux 主机上的完整流程：补齐基础镜像、按需 fast-forward 拉取、构建带提交号的镜像、写入 `.env`、重启并等待健康检查。适用于没有 Go 和 Node 的主机，构建全部在容器内完成。

```sh
git clone git@github.com:AL0NZ0/DataDeck.git /opt/datadeck && cd /opt/datadeck
./deploy/host.sh              # 拉取远端最新提交后构建重启
./deploy/host.sh --no-pull    # 用当前工作区代码构建，便于 rsync 后验证
```

- 基础镜像默认从 `docker.m.daocloud.io/library` 拉取后打成本地同名标签，可用 `DATADECK_BASE_MIRROR` 覆盖。Docker Hub 不可达时这一点是必需的。
- 镜像标签为 `datadeck:<短提交号>`，工作区有未提交改动时追加 `-dirty`，旧镜像保留可用于回滚。
- `NPM_REGISTRY` 和 `GOPROXY` 默认指向国内镜像，可覆盖。
- 脚本不创建 `.env` 以外的配置，端口仍由 `DATADECK_PORT` 控制，默认只发布到宿主机回环。
- 没有 `docker compose` 插件的主机需要独立 `docker-compose`，脚本会两种都尝试。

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

服务以动态用户运行，写入 `/var/lib/datadeck`。需要外部配置时仅将所需的 `TZ`、`DATADECK_S3_*`、`DATADECK_DINGTALK_*` 放在 root 拥有、0600 的 `/etc/datadeck/datadeck.env`。Compose 的镜像、端口变量不适用。异机使用 SSH 本地转发，例如 `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 <已授权的主机别名>`。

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

状态根目录下的 `sync.json` 是任务及游标，`sync.json.inspection/` 是巡检报告，`sync.json.alerts.json` 是监控规则、静默期限及事件，`assets.json` 是数据库资产（含加密后的密码），`secret.key` 是解密用的密钥，`backups/` 含归档与清单。停机备份时一起保留。**`assets.json` 与 `secret.key` 必须成对备份**：只恢复其中一个会导致已保存的密码无法解密，需要重新填写。`secret.key` 一旦更换，旧密文全部失效。归档未加密，使用受控加密盘。开发模式默认路径与部署不同，迁移时需按 [README](../README.md) 核对原路径和权限。

[告警中心](../README.md#告警中心)复用现有钉钉环境变量和状态卷，无需额外端口。更新前记录哪些规则已启用，再暂停规则、停机备份。服务重启后检查机器人配置、重新连接数据库并逐条启用，核实最近采样时间和回执。没有规则时不会自动监控。回退到旧版本后旧程序忽略告警文件，数据库告警会停止，保留文件供再次升级使用。生产推送和生产回滚未实测。

`GET /healthz` 返回 HTTP 204 仅表示平台 HTTP 进程可响应。部署后检查首页、数据卷权限、历史任务和备份清单，用演示库试验一次备份及恢复。保存为资产的连接会加密持久化并在重启后自动重连，日志会打印重连结果，页面顶部也会列出失败的资产；临时连接仍需重新输入密码。恢复旧状态可能回退游标，先核对真实目标库再启用调度。程序回滚无法撤销已提交到外部数据库的写入。
