# 本地 MinIO 兼容性验证

仅供开发测试。`make minio-integration` 只使用本机 OrbStack 的 Unix 套接字，创建一次性容器、随机凭据、回环端口与空桶。退出时停止并移除该容器。不会读取业务连接或复用已配置的 S3 桶。

没有缓存官方镜像时，可使用同一发行版 `RELEASE.2025-09-07T16-13-09Z` 对应的 Go 模块。以下流程在 Apple Silicon 的 OrbStack 上验证过。构建时需下载源码和依赖。测试镜像不带发布版构建标识，仅用于隔离验证，禁止当作官方发行镜像发布。

```sh
(
  set -eu
  version=v0.0.0-20250907161309-07c3a429bfed
  case "$(docker --context orbstack info --format '{{.Architecture}}')" in
    aarch64|arm64) arch=arm64 ;;
    x86_64|amd64) arch=amd64 ;;
    *) exit 1 ;;
  esac
  work=$(mktemp -d)
  cd "$work"
  go mod download -json "github.com/minio/minio@$version" > source.json
  src=$(python3 -c 'import json; print(json.load(open("source.json"))["Dir"])')
  (cd "$src" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -o "$work/minio" .)
  printf '%s\n' 'FROM scratch' 'COPY minio /minio' 'ENV HOME=/tmp MINIO_BROWSER=off' 'ENTRYPOINT ["/minio"]' > Dockerfile
  docker --context orbstack build --network=none --pull=false -t datadeck-test/minio:07c3a429bfed .
)
make minio-integration
```

本地源码镜像只在没有上述官方镜像时使用。验证覆盖单对象条件上传、完整 SHA-256 读取、本地清理、远端取回与归档重新打开。其他 S3 兼容网关返回的头字段可能不同，缺少完整摘要的对象保持待核验。
