.PHONY: browser-ci build run test integration adapters-integration minio-integration smoke overview-smoke schedules-smoke sync-smoke compare-smoke monitor-smoke backup-smoke inspection-smoke automation-smoke team-smoke live-smoke performance-smoke changes-smoke profiles-smoke alerts-smoke engines-smoke live-postgres-smoke frontend
PORT ?= 7788
NPM_REGISTRY ?= https://registry.npmmirror.com
GOPROXY ?= https://mirrors.aliyun.com/goproxy/,https://goproxy.cn
export GOPROXY

# Never let a normal make target pick up a developer's standalone test
# endpoints. Use an explicit go test -run to target a provisioned fixture.
unexport DATADECK_TEST_CLICKHOUSE DATADECK_TEST_DORIS DATADECK_TEST_ES DATADECK_TEST_KAFKA
unexport DATADECK_TEST_MONGO_URI DATADECK_TEST_RABBITMQ_URL DATADECK_TEST_ROCKETMQ_ADDR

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
	go test -tags=integration -race -count=1 -timeout=8m -v .

adapters-integration:
	go test -tags=integration,adapters -race -count=1 -timeout=8m -run '^Test(DisposableAdapters|ClickHouseSQLSync|DiagnosticClickHouse|DiagnosticESIntegration|DiagnosticMongoIntegration|ESLogsIntegration)$$' -v .

minio-integration:
	go test -tags=minio -race -count=1 -timeout=100s -run '^TestBackupMinIO$$' -v .

smoke: build
	npm --prefix web test
	cd web && node tests/result-sort.mjs

overview-smoke: build
	cd web && node tests/overview.mjs && node tests/pools.mjs && node tests/metrics.mjs

schedules-smoke: build
	cd web && node tests/schedules.mjs

sync-smoke: build
	cd web && node tests/sync.mjs && node tests/sync-review.mjs && node tests/write-history.mjs

compare-smoke: build
	cd web && node tests/compare.mjs

monitor-smoke: build
	cd web && node tests/monitor.mjs

backup-smoke: build
	cd web && node tests/backup.mjs && node tests/restore-history.mjs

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
	cd web && node tests/performance.mjs && node tests/slow-history.mjs

live-postgres-smoke: build
	cd web && node tests/live-postgres.mjs

alerts-smoke: build
	cd web && node tests/alerts.mjs

profiles-smoke: build
	cd web && node tests/profiles.mjs

engines-smoke: build
	cd web && node tests/engines.mjs && node tests/mongo-browser.mjs

# These fixtures use ephemeral state and synthetic data. Keep Docker-backed
# browser tests in their dedicated targets.
browser-ci: build
	cd web && set -e && for suite in result-sort polling sync-review write-history backup restore-history changes schedules overview metrics alerts engines; do \
		echo "Browser test $$suite"; \
		node "tests/$$suite.mjs"; \
	done
