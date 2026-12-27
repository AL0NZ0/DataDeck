package main

import (
	"context"
	"database/sql"
)

type monitorAdapter struct {
	sample  func(context.Context, *source, *liveSnapshot)
	inspect func(*inspectionReport, context.Context, *source)
}

// SQL inspections use only the existing connection pool, never a new handle.
func inspectDB(check func(*inspectionReport, context.Context, *sql.DB)) func(*inspectionReport, context.Context, *source) {
	return func(r *inspectionReport, ctx context.Context, src *source) {
		check(r, ctx, src.db)
	}
}

func sampleWorkbench(_ context.Context, src *source, r *liveSnapshot) {
	src.workbench.sample(src, r)
}

var engineMonitoring = map[string]monitorAdapter{
	"mysql":         {sampleMySQL, inspectDB((*inspectionReport).inspectMySQL)},
	"postgres":      {samplePostgres, inspectDB((*inspectionReport).inspectPG)},
	"sqlite":        {sampleWorkbench, (*inspectionReport).inspectSQLite},
	"clickhouse":    {sampleClickHouse, inspectDB((*inspectionReport).inspectCH)},
	"doris":         {sampleDoris, inspectDB((*inspectionReport).inspectDoris)},
	"redis":         {sampleRedis, (*inspectionReport).inspectRedis},
	"kafka":         {sampleKafka, (*inspectionReport).inspectKafka},
	"elasticsearch": {sampleElasticsearch, (*inspectionReport).inspectElasticsearch},
	"mongodb":       {sampleMongo, (*inspectionReport).inspectMongo},
	"rabbitmq":      {sampleRabbit, (*inspectionReport).inspectRabbit},
	"rocketmq":      {sampleRocket, (*inspectionReport).inspectRocket},
}
