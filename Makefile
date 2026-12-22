.PHONY: build run test integration minio-integration smoke sync-smoke compare-smoke monitor-smoke backup-smoke inspection-smoke automation-smoke team-smoke live-smoke performance-smoke changes-smoke profiles-smoke alerts-smoke live-postgres-smoke frontend
PORT ?= 7788
NPM_REGISTRY ?= https://registry.npmmirror.com
GOPROXY ?= https://mirrors.aliyun.com/goproxy/,https://goproxy.cn
export GOPROXY

build: frontend
	CGO_ENABLED=1 go build -trimpath -o datadeck .

web/node_modules/.package-lock.json: web/package.json web/package-lock.json
	npm --prefix web ci --registry="$(NPM_REGISTRY)" --replace-registry-host=always --no-audit --no-fund

frontend: web/node_modules/.package-lock.json
	npm --prefix web run build

run: build
	./datadeck -port $(PORT)

test: frontend
	go test -race ./...
	go vet ./...

integration:
	go test -tags=integration -race -count=1 -timeout=210s -v .

minio-integration:
	go test -tags=minio -race -count=1 -timeout=100s -run '^TestBackupMinIO$$' -v .

smoke: web/node_modules/.package-lock.json
	PORT=$(PORT) npm --prefix web test

sync-smoke: build
	cd web && node tests/sync.mjs

compare-smoke: build
	cd web && node tests/compare.mjs

monitor-smoke: build
	cd web && node tests/monitor.mjs

backup-smoke: build
	cd web && node tests/backup.mjs

team-smoke: build
	cd web && node tests/team.mjs

automation-smoke: build
	cd web && node tests/automation.mjs

inspection-smoke: build
	cd web && node tests/inspection.mjs

live-smoke: build
	cd web && node tests/live.mjs

changes-smoke: build
	cd web && node tests/changes.mjs

performance-smoke: build
	cd web && node tests/performance.mjs

live-postgres-smoke: build
	cd web && node tests/live-postgres.mjs

alerts-smoke: build
	cd web && node tests/alerts.mjs

profiles-smoke: build
	cd web && node tests/profiles.mjs
