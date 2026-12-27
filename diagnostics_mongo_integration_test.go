//go:build integration && adapters

package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// The member advertises its own loopback address inside the disposable
// container. The test client always uses the mapped port in direct mode.
func TestDiagnosticMongoIntegration(t *testing.T) {
	const dbName = "dd_diag"
	pass := rand.Text()
	port := startContainer(t, "mongo:7", 27017, []string{"MONGO_INITDB_ROOT_USERNAME=ddtest", "MONGO_INITDB_ROOT_PASSWORD=" + pass},
		"bash", "-ec", `umask 077
openssl rand -base64 128 > /tmp/replica-key
chown mongodb /tmp/replica-key
exec docker-entrypoint.sh mongod --replSet dd --keyFile /tmp/replica-key --bind_ip_all`)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	conn, err := newMongoConn(config{Kind: "mongodb", Name: "diagnostics", Host: "127.0.0.1", Port: port, User: "ddtest", Password: pass, Database: dbName})
	if err != nil {
		t.Fatal("temporary MongoDB client unavailable")
	}
	defer conn.close()
	for conn.ping(ctx) != nil {
		if ctx.Err() != nil {
			t.Fatal("temporary MongoDB did not become ready")
		}
		time.Sleep(500 * time.Millisecond)
	}
	member := bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: "localhost:27017"}}
	rs := bson.D{{Key: "_id", Value: "dd"}, {Key: "members", Value: bson.A{member}}}
	if err := conn.admin().RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: rs}}).Err(); err != nil {
		t.Fatal(mongoExecError(err, "cannot initialize disposable replica set"))
	}
	src := &source{Info: info{Kind: "mongodb", Database: dbName}, mongo: conn}
	for {
		status, err := diagnosticMongo(ctx, src, "replica")
		if err == nil && len(status.Rows) == 1 && status.Rows[0][1] == "PRIMARY" && status.Rows[0][2] == int64(1) {
			// A PRIMARY can still be completing its election transition.
			var hello struct {
				Writable bool `bson:"isWritablePrimary"`
			}
			if err := conn.admin().RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err == nil && hello.Writable {
				break
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("replica health unavailable: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	db := conn.database()
	orders := db.Collection("orders")
	if _, err := orders.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "seq", Value: 1}}}); err != nil {
		t.Fatal(mongoExecError(err, "index fixture unavailable"))
	}
	if _, err := orders.InsertOne(ctx, bson.D{{Key: "seq", Value: 42}}); err != nil {
		t.Fatal("seed failed")
	}
	if err := orders.FindOne(ctx, bson.D{{Key: "seq", Value: 42}}).Err(); err != nil {
		t.Fatal("index lookup failed")
	}
	indexes, err := diagnosticMongo(ctx, src, "indexes")
	if err != nil || len(indexes.Rows) != 2 || indexes.Truncated {
		t.Fatalf("index stats: %v rows=%d", err, len(indexes.Rows))
	}
	found := false
	for _, row := range indexes.Rows {
		if row[0] == "orders" && row[1] == "seq_1" && row[2].(int64) > 0 {
			found = true
		}
	}
	if !found {
		t.Fatal("index access not reported")
	}
	slow, err := diagnosticMongo(ctx, src, "slow")
	if err != nil || len(slow.Rows) != 0 {
		t.Fatalf("slow operation sample: %v rows=%d", err, len(slow.Rows))
	}
	for i := 0; i < mongoDiagnosticCollections; i++ {
		if err := db.CreateCollection(ctx, fmt.Sprintf("sample_%d", i)); err != nil {
			t.Fatal("create bounded collection fixture failed")
		}
	}
	indexes, err = diagnosticMongo(ctx, src, "indexes")
	if err != nil || !indexes.Truncated || len(indexes.Rows) < mongoDiagnosticCollections || len(indexes.Rows) > mongoDiagnosticCollections+1 {
		t.Fatalf("failed to cap index queries: %v rows=%d", err, len(indexes.Rows))
	}
}
