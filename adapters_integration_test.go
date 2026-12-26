//go:build integration && adapters

package main

import (
	"context"
	"crypto/rand"
	"net"
	"strconv"
	"testing"
	"time"
)

// The standalone integration tests also support manually provided fixtures.
// This suite always overrides their endpoints and credentials, even if the
// shell already has DATADECK_TEST_* variables set.
func TestDisposableAdapters(t *testing.T) {
	const host = "127.0.0.1"
	endpoint := func(port int) string { return net.JoinHostPort(host, strconv.Itoa(port)) }
	ready := func(t *testing.T, c config) {
		t.Helper()
		c.Host, c.Name = host, "isolated"
		end := time.Now().Add(75 * time.Second)
		for time.Now().Before(end) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			s, err := openSource(ctx, c)
			cancel()
			if err == nil {
				s.close()
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatalf("temporary %s service failed to become ready", c.Kind)
	}
	t.Run("clickhouse", func(t *testing.T) {
		pass := rand.Text()
		ports, _ := startDatabaseContainer(t, "clickhouse/clickhouse-server:25.3-alpine", []int{9000, 8123}, []string{"CLICKHOUSE_USER=ddtest", "CLICKHOUSE_PASSWORD=" + pass, "CLICKHOUSE_DB=dd_test"})
		t.Setenv("DATADECK_TEST_CLICKHOUSE", "1")
		t.Setenv("DATADECK_TEST_CLICKHOUSE_NATIVE", endpoint(ports[0]))
		t.Setenv("DATADECK_TEST_CLICKHOUSE_HTTP", endpoint(ports[1]))
		t.Setenv("DATADECK_TEST_CLICKHOUSE_USER", "ddtest")
		t.Setenv("DATADECK_TEST_CLICKHOUSE_PASSWORD", pass)
		t.Setenv("DATADECK_TEST_CLICKHOUSE_DB", "dd_test")
		ready(t, config{Kind: "clickhouse", Protocol: "native", Port: ports[0], Database: "dd_test", User: "ddtest", Password: pass})
		t.Run("workbench", TestClickHouseIntegration)
		t.Run("sync", TestClickHouseSyncIntegration)
		t.Run("changes", TestDirectClickHouseIntegration)
	})
	t.Run("mongo", func(t *testing.T) {
		pass := rand.Text()
		port := startContainer(t, "mongo:7", 27017, []string{"MONGO_INITDB_ROOT_USERNAME=ddtest", "MONGO_INITDB_ROOT_PASSWORD=" + pass})
		t.Setenv("DATADECK_TEST_MONGO_URI", "mongodb://ddtest:"+pass+"@"+endpoint(port)+"/?authSource=admin")
		ready(t, config{Kind: "mongodb", Port: port, User: "ddtest", Password: pass})
		TestMongoIntegration(t)
	})
	t.Run("rabbit", func(t *testing.T) {
		pass := rand.Text()
		port := startContainer(t, "rabbitmq:3.13-management-alpine", 15672, []string{"RABBITMQ_DEFAULT_USER=ddtest", "RABBITMQ_DEFAULT_PASS=" + pass})
		t.Setenv("DATADECK_TEST_RABBITMQ_URL", "http://"+endpoint(port))
		t.Setenv("DATADECK_TEST_RABBITMQ_USER", "ddtest")
		t.Setenv("DATADECK_TEST_RABBITMQ_PASS", pass)
		ready(t, config{Kind: "rabbitmq", Port: port, User: "ddtest", Password: pass})
		TestRabbitIntegration(t)
	})
	t.Run("elasticsearch", func(t *testing.T) {
		port := startContainer(t, "docker.elastic.co/elasticsearch/elasticsearch:8.17.3", 9200, []string{"discovery.type=single-node", "xpack.security.enabled=false", "ES_JAVA_OPTS=-Xms512m -Xmx512m"})
		t.Setenv("DATADECK_TEST_ES", "1")
		t.Setenv("DATADECK_TEST_ES_URL", "http://"+endpoint(port))
		t.Setenv("DATADECK_TEST_ES_USER", "")
		t.Setenv("DATADECK_TEST_ES_PASSWORD", "")
		ready(t, config{Kind: "elasticsearch", Port: port})
		TestElasticsearchIntegration(t)
	})
	t.Run("kafka", func(t *testing.T) {
		listener, err := net.Listen("tcp4", host+":0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		listener.Close()
		startMappedDatabase(t, "apache/kafka:3.9.0", []int{9092}, map[int]int{9092: port}, []string{
			"KAFKA_NODE_ID=1", "KAFKA_PROCESS_ROLES=broker,controller",
			"KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://" + endpoint(port),
			"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
		})
		t.Setenv("DATADECK_TEST_KAFKA", "1")
		t.Setenv("DATADECK_TEST_KAFKA_BROKER", endpoint(port))
		ready(t, config{Kind: "kafka", Port: port})
		TestKafkaIntegration(t)
	})
}
