#!/usr/bin/env bash
# 在目标 Linux 主机上构建并运行 DataDeck。仓库根目录执行。
#
#   ./deploy/host.sh            # 拉取当前分支最新代码，构建并重启
#   ./deploy/host.sh --no-pull  # 用工作区代码构建，便于本地 rsync 后验证
#
# 依赖：docker、docker-compose（或 compose 插件）、可访问 GitHub 与 npm/Go 镜像源。
# 端口默认只发布到宿主机回环，远程访问请用 SSH 本地转发，不要把端口暴露到共享网络。
set -euo pipefail

cd "$(dirname "$0")/.."

pull=1
[[ "${1:-}" == "--no-pull" ]] && pull=0

compose() {
  if docker compose version >/dev/null 2>&1; then
    docker compose "$@"
  elif command -v docker-compose >/dev/null 2>&1; then
    docker-compose "$@"
  else
    echo "未找到 docker compose 或 docker-compose" >&2
    exit 1
  fi
}

# 国内网络下替换基础镜像来源，构建参数与运行时镜像标签都从这里取。
mirror="${DATADECK_BASE_MIRROR:-docker.m.daocloud.io/library}"
for img in golang:1.26-bookworm node:22-bookworm-slim debian:bookworm-slim; do
  if ! docker image inspect "$img" >/dev/null 2>&1; then
    echo "拉取基础镜像 $mirror/$img"
    docker pull "$mirror/$img"
    docker tag "$mirror/$img" "$img"
  fi
done

if [[ $pull == 1 ]]; then
  git fetch origin --prune
  git merge --ff-only "origin/$(git rev-parse --abbrev-ref HEAD)"
fi

sha="$(git rev-parse --short HEAD)"
dirty=""
git diff --quiet || dirty="-dirty"
tag="datadeck:${sha}${dirty}"
echo "构建 $tag"

# 仓库默认指向 Docker Hub 的官方镜像名，本地已 tag，确保提示可见。
DOCKER_BUILDKIT="${DOCKER_BUILDKIT:-0}" docker build \
  --build-arg NPM_REGISTRY="${NPM_REGISTRY:-https://registry.npmmirror.com}" \
  --build-arg GOPROXY="${GOPROXY:-https://mirrors.aliyun.com/goproxy/,https://goproxy.cn}" \
  -t "$tag" -t datadeck:local .

[[ -f .env ]] || (umask 077 && cp .env.example .env)
sed -i.bak "s|^DATADECK_IMAGE=.*|DATADECK_IMAGE=${tag}|" .env && rm -f .env.bak

compose -p datadeck up -d --no-build --pull never
compose -p datadeck ps

echo "等待健康检查"
for i in $(seq 1 30); do
  if compose -p datadeck exec -T datadeck datadeck -healthcheck >/dev/null 2>&1; then
    port="$(grep -E '^DATADECK_PORT=' .env | cut -d= -f2)"
    echo "就绪：http://127.0.0.1:${port:-7788}"
    exit 0
  fi
  sleep 2
done
echo "健康检查未通过，查看日志：" >&2
compose -p datadeck logs --tail 40 >&2
exit 1