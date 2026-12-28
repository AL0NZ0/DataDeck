# 平台状态备份与隔离演练

这是可选的 Linux 单机离线备份。只支持仓库 [datadeck.service](systemd/datadeck.service) 的单实例布局，默认不安装、不启用。每次备份会中断访问，**从停止服务到完整状态目录复制落盘后重新启动**。归档越大，停机越长。不能接受定期停机、存在跨窗口写入、使用 Compose、Kubernetes、自定义路径或共享卷时，请勿启用此定时器。

本地已用合成状态目录、真实 SQLite 和模拟服务命令测试复制、校验、失败保护与清理。没有在 Linux systemd 或目标主机上执行安装、定时停机、自动拉起或生产恢复。下列主机命令均未在目标机验证，写入前须确认变更窗口、影响及回退并获得批准。

## 覆盖范围与前提

- 主机使用当前版本的 `datadeck.service`、`/usr/bin/systemctl`、`DynamicUser=yes` 和 `StateDirectory=datadeck`。只读源目录为 `/var/lib/datadeck`，兼容 systemd 指向 `/var/lib/private/datadeck` 的链接。源内必须均为私有普通文件或目录，禁止链接、设备、套接字、FIFO、子挂载和其他进程写入。
- 整目录复制包含任务和游标、资产及自动化密钥与密文、工单、巡检、告警、两套 SQLite 及其 WAL、SHM、回滚日志、自动生成的 TLS 证书和私钥、`backups/` 清单及本地归档。不会连接业务库、发送通知或下载远端对象。**服务本身重启后会按原设置重连、恢复部分监控和调度**，重启也可能使待执行工单失效或使计划暂停。
- 单独安全保管版本、二进制、服务单元、`/etc/datadeck/datadeck.env`、外置 TLS 证书和远端归档。平台状态回退不会撤销业务库已完成的写入。启用前排除同步、恢复、备份、预约工单及其他写入冲突。工具不判断业务是否空闲。
- 使用本机支持 `flock` 和原子重命名的加密文件系统。备份根目录固定为 `/var/backups/datadeck`，root 所有、0700、不可为链接。副本目录为 0700，文件为 0600。快照包含密钥与业务归档，未另行加密，禁止公开或提交。默认保留 7 份，备份期间另需至少两份完整副本、SQLite 临时空间和增长余量。独立做好受控异机副本，同机目录无法应对整机损坏。

## 安装与启用

在匹配目标系统架构和 glibc 的 Linux 构建机上使用仓库要求的 Go 与 C 编译器。从仓库根目录构建并核对单元。建议先在隔离测试机评估停机和总耗时。

```sh
go test -race ./deploy/statebackup
BUILD_DIR="$(mktemp -d)"
CGO_ENABLED=1 go build -trimpath -o "$BUILD_DIR/datadeck-state-backup" ./deploy/statebackup
sudo install -d -o root -g root -m 0700 /var/backups/datadeck
sudo install -D -o root -g root -m 0755 "$BUILD_DIR/datadeck-state-backup" /usr/local/libexec/datadeck-state-backup
sudo install -m 0644 deploy/systemd/datadeck-state-backup.service deploy/systemd/datadeck-state-backup.timer /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/datadeck-state-backup.service /etc/systemd/system/datadeck-state-backup.timer
sudo systemctl daemon-reload
```

首次只在批准的停机窗口内手动触发备份单元。不要直接调用 `backup` 或 `recover`，它们依赖单元提供的私有运行目录和退出保护。确认服务健康、登录、计划、工单与监控状态，再进行独立演练。

```sh
sudo systemctl start datadeck-state-backup.service
sudo systemctl is-active datadeck.service
sudo journalctl -u datadeck-state-backup.service -n 20 --no-pager
sudo ls -1 /var/backups/datadeck
```

从成功日志或目录列表选取完整快照名，不传路径。演练只读取快照，在备份根目录新建独立临时副本，校验后清理。它不会停止、启动或连接 DataDeck，不接受恢复目标，也不覆盖现有状态。可在原服务在线时执行，不能与备份并发。

```sh
sudo /usr/local/libexec/datadeck-state-backup drill '<完整快照名>'
```

确认每天均有足够的维护窗口后，才启用 [定时器](systemd/datadeck-state-backup.timer)。默认按**主机本地时间**每天 03:35 触发，精度 1 分钟，错过后不补跑。此时间与应用的 TZ 设置相互独立。通过 systemd 覆盖配置调整 `OnCalendar` 或 [备份单元](systemd/datadeck-state-backup.service) 中 `backup 7` 的保留份数（1 至 365）时，先用空赋值清除旧的同名列表，再设置新值。保留 `ExecStopPost`，按测试耗时调整默认 30 分钟的启动总超时。超时覆盖停机复制、重启、校验和清理全过程。

```sh
sudo systemctl enable --now datadeck-state-backup.timer
sudo systemctl list-timers datadeck-state-backup.timer
```

## 校验与失败保护

备份和演练对目录加非阻塞排他锁。仅原服务为 active 时记录恢复标记并请求停止，复制前后都要求 inactive。停止、复制或确认状态失败均尝试恢复服务。若进程超时退出或第一次启动失败，`ExecStopPost` 仅在恢复标记存在时再次尝试启动，不依赖备份盘中的文件。服务状态为 active 只表示 systemd 已拉起进程，仍须按[部署说明](README.md)复查健康和登录。断电、主机故障或重复启动失败无法保证自动恢复，应监控两个服务的失败状态和最新成功快照时间。

每份快照由 `state/` 和 `manifest.json` 组成。清单包含目录、每份文件的长度和 SHA-256，清单摘要写入 UTC 时间戳后的快照名。重新复制并比对全树后，在隔离副本上执行 SQLite 完整性及关键表、可用管理员检查，验证两类加密数据与密钥匹配、自动证书与私钥匹配、JSON 格式及清单所列本地归档的长度和摘要。摘要可发现意外损坏，不能防御有权限同时改写快照和目录名的人。演练不验证真实账号登录、证书有效期、远端对象或业务数据恢复。

只有原服务恢复、校验和演练均成功，才原子发布新快照，并按 UTC 名称轮换。清单损坏时停止轮换，保留已发布的新快照。中断可能留下 `.partial-*` 或 `.drill-*` 私有目录，确认没有活动任务后按审批单独处理。不要将临时目录当作有效备份。

## 回退与实际恢复

撤销定时备份仅停用定时器，不中断正在运行的备份。等待当前单元结束并核对 `datadeck.service`、健康检查和任务状态，保留快照。若原服务未恢复，立即检查单元、配置、磁盘和状态目录，按已批准的恢复方案处理。

```sh
sudo systemctl disable --now datadeck-state-backup.timer
sudo systemctl status datadeck-state-backup.service datadeck.service --no-pager
```

实际恢复需另行批准。先隔离访问和外部连接，暂停调度，确认没有执行中的工单和写入，停机保留当前状态、程序和配置作为回退点。选择已通过演练的快照，在新建空目录还原完整 `state/`，保留密钥、数据库及日志的同一时间点，核对权限及 DynamicUser 所有权映射，不要把快照覆盖到原目录或替换 systemd 管理的符号链接。切换到匹配版本和配置后在隔离环境核对登录、审计、归档、游标、权限、告警与真实目标库状态，确认无误再放行。若失败，停机切回保留的整套状态、程序和配置。恢复旧状态可能重新启用旧账号或密码，必须重新核对授权。
