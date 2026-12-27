package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"database/sql"
	"errors"
	"net"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The source owns its driver handle. An absent open function reserves an
// engine for internal fixtures, so config normalization cannot expose it.
type engineConnection struct {
	open         func(*source, config) error
	ping         func(context.Context, *source) error
	close        func(*source)
	connectError func(error) error
}

var errConnectionUnavailable = errors.New("连接未初始化或已关闭")

const (
	sourceMaxOpenConns = 4
	sourceMaxIdleConns = 2
	sourceConnLifetime = 10 * time.Minute
)

var engineConnections = map[string]engineConnection{
	"sqlite":     sqlConnection(nil),
	"mysql":      sqlConnection(openMySQL),
	"doris":      sqlConnection(openMySQL),
	"postgres":   sqlConnection(openPostgres),
	"clickhouse": sqlConnection(openClickHouse),
	"redis": {
		open: openRedis,
		ping: func(ctx context.Context, s *source) error {
			if s.cache == nil {
				return errConnectionUnavailable
			}
			return s.cache.Ping(ctx).Err()
		},
		close: func(s *source) {
			if s.cache != nil {
				_ = s.cache.Close()
			}
		},
		connectError: sqlConnectError,
	},
	"kafka": {
		open: openKafka,
		ping: func(ctx context.Context, s *source) error {
			if s.kafkaRaw == nil {
				return errConnectionUnavailable
			}
			return s.kafkaRaw.Ping(ctx)
		},
		close: func(s *source) {
			if s.kafkaRaw != nil {
				s.kafkaRaw.Close()
			}
		},
		connectError: func(err error) error {
			var network *net.OpError
			if errors.As(err, &network) {
				return sqlConnectError(err)
			}
			return errors.New("连接失败，请检查 Broker 地址、SASL 认证与 TLS 配置")
		},
	},
	"elasticsearch": {
		open: func(s *source, c config) error { s.es = newESClient(c); return nil },
		ping: func(ctx context.Context, s *source) error {
			if s.es == nil || s.es.client == nil {
				return errConnectionUnavailable
			}
			return s.es.ping(ctx)
		},
		close: func(s *source) {
			if s.es != nil && s.es.client != nil {
				s.es.close()
			}
		},
		connectError: esConnectError,
	},
	"mongodb": {
		open:  func(s *source, c config) (err error) { s.mongo, err = newMongoConn(c); return err },
		ping:  func(ctx context.Context, s *source) error { return s.mongo.ping(ctx) },
		close: func(s *source) { s.mongo.close() },
		connectError: func(error) error {
			return errors.New("无法连接 MongoDB，请检查地址、账号、密码、认证库与 TLS 配置")
		},
	},
	"rabbitmq": {
		open:  func(s *source, c config) (err error) { s.rabbit, err = newRabbitConn(c); return err },
		ping:  func(ctx context.Context, s *source) error { return s.rabbit.ping(ctx) },
		close: func(s *source) { s.rabbit.close() },
		connectError: func(error) error {
			return errors.New("无法连接 RabbitMQ 管理接口，请检查地址、账号、密码、vhost 与 TLS 配置")
		},
	},
	"rocketmq": {
		open:  func(s *source, c config) (err error) { s.rocket, err = newRocketConn(c); return err },
		ping:  func(ctx context.Context, s *source) error { return s.rocket.ping(ctx) },
		close: func(s *source) { s.rocket.close() },
		connectError: func(error) error {
			return errors.New("无法连接 RocketMQ NameServer，请检查地址、认证配置与网络")
		},
	},
}

func openSource(ctx context.Context, c config) (*source, error) {
	if err := c.normalize(); err != nil {
		return nil, err
	}
	conn := engineConnections[c.Kind]
	if err := ctx.Err(); err != nil {
		// Some drivers start background discovery as soon as they are created.
		return nil, conn.connectError(err)
	}
	s := &source{
		Info:     info{ID: rand.Text(), Name: c.Name, Kind: c.Kind, Database: c.Database, Writable: c.Writable, TLS: c.TLS, Protocol: c.Protocol, SASL: c.SASL},
		endpoint: endpointKey(c),
		identity: connectionIdentity(c),
	}
	if err := conn.open(s, c); err != nil {
		s.close()
		return nil, err
	}
	if s.db != nil {
		s.db.SetMaxOpenConns(sourceMaxOpenConns)
		s.db.SetMaxIdleConns(sourceMaxIdleConns)
		s.db.SetConnMaxLifetime(sourceConnLifetime)
	}
	if err := s.ping(ctx); err != nil {
		s.close()
		return nil, conn.connectError(err)
	}
	return s, nil
}

func (s *source) ping(ctx context.Context) error {
	if s == nil || s.closed.Load() {
		return errConnectionUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ping := engineConnections[s.Info.Kind].ping
	if ping == nil {
		return errConnectionUnavailable
	}
	err := ping(ctx, s)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if s.closed.Load() {
		return errConnectionUnavailable
	}
	return err
}

func (s *source) close() {
	// Closing idle HTTP connections alone would allow a later probe to dial
	// again. Keep driver pointers stable for concurrent readers.
	if s == nil || s.closed.Swap(true) {
		return
	}
	if release := engineConnections[s.Info.Kind].close; release != nil {
		release(s)
	}
}

func sqlConnection(open func(*source, config) error) engineConnection {
	return engineConnection{
		open: open,
		ping: func(ctx context.Context, s *source) error {
			if s.db == nil {
				return errConnectionUnavailable
			}
			return s.db.PingContext(ctx)
		},
		close: func(s *source) {
			if s.db != nil {
				_ = s.db.Close()
			}
			if s.writer != nil {
				_ = s.writer.Close()
			}
		},
		connectError: sqlConnectError,
	}
}

func sqlConnectError(err error) error {
	var network *net.OpError
	if errors.As(err, &network) {
		return errors.New("无法连接数据库，请检查网络、主机和端口")
	}
	return errors.New("连接失败，请检查账号、密码、库名和 TLS 配置")
}

func connectionTLS(c config) *tls.Config {
	if !c.TLS {
		return nil
	}
	return &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
}

func connectionAddress(c config) string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
}

// SelectDB / Doris uses the MySQL wire protocol. Only connection mechanics
// are shared; ticket eligibility, SQL syntax and execution stay engine-specific.
func openMySQL(s *source, c config) error {
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = c.User, c.Password, "tcp", connectionAddress(c), c.Database
	cfg.Timeout = 6 * time.Second
	cfg.TLS = connectionTLS(c)
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		if c.Kind == "doris" {
			return errors.New("SelectDB / Doris 连接参数有误")
		}
		return errors.New("MySQL 连接参数有误")
	}
	s.db = sql.OpenDB(connector)
	return nil
}

func openPostgres(s *source, c config) error {
	mode := "disable"
	if c.TLS {
		mode = "verify-full"
	}
	// Never interpolate user input into a DSN. Disable implicit alternate hosts.
	u := url.URL{Scheme: "postgres", Host: connectionAddress(c), User: url.User(c.User), Path: "/" + c.Database, RawQuery: "sslmode=" + mode + "&connect_timeout=6"}
	cfg, err := pgx.ParseConfig(u.String())
	if err != nil {
		return errors.New("PostgreSQL 连接参数有误")
	}
	cfg.Password = c.Password
	cfg.Host, cfg.Port, cfg.Database, cfg.User = c.Host, uint16(c.Port), c.Database, c.User
	cfg.Fallbacks = nil
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	s.db = stdlib.OpenDB(*cfg)
	return nil
}

func openRedis(s *source, c config) error {
	index, _ := strconv.Atoi(c.Database)
	s.cache = redis.NewClient(&redis.Options{
		Addr: connectionAddress(c), Username: c.User, Password: c.Password, DB: index,
		Protocol: 2, MaxRetries: -1, DialTimeout: 5 * time.Second, ReadTimeout: 60 * time.Second,
		ContextTimeoutEnabled: true, PoolSize: 4, DisableIdentity: true, TLSConfig: connectionTLS(c),
	})
	return nil
}

func openClickHouse(s *source, c config) error {
	s.db = clickhouse.OpenDB(clickHouseOptions(c))
	return nil
}

func clickHouseOptions(c config) *clickhouse.Options {
	opts := &clickhouse.Options{
		Protocol:        clickhouse.Native,
		Addr:            []string{connectionAddress(c)},
		Auth:            clickhouse.Auth{Database: c.Database, Username: c.User, Password: c.Password},
		DialTimeout:     6 * time.Second,
		ReadTimeout:     60 * time.Second,
		MaxOpenConns:    sourceMaxOpenConns,
		MaxIdleConns:    sourceMaxIdleConns,
		ConnMaxLifetime: sourceConnLifetime,
		TLS:             connectionTLS(c),
	}
	if c.Protocol == "http" {
		opts.Protocol = clickhouse.HTTP
	}
	return opts
}

func openKafka(s *source, c config) error {
	opts, err := kafkaClientOpts(c)
	if err != nil {
		return err
	}
	s.dial = opts
	cl, err := kgo.NewClient(append(slices.Clone(opts), kgo.ClientID("datadeck"))...)
	if err != nil {
		return errors.New("Kafka 连接参数有误")
	}
	s.kafkaRaw = cl
	s.kafka = kadm.NewClient(cl)
	return nil
}
