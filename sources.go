package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type info struct {
	ProfileID   string `json:"profileId,omitempty"`
	Environment string `json:"environment,omitempty"`
	ID          string `json:"id"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Database    string `json:"database"`
	Writable    bool   `json:"writable"`
	Demo        bool   `json:"demo"`
	TLS         bool   `json:"tls"`
	Protocol    string `json:"protocol,omitempty"`
	SASL        string `json:"sasl,omitempty"`
	SyncOnly    bool   `json:"syncOnly,omitempty"`
}

type config struct {
	Kind     string `json:"kind"`
	Name     string `json:"name"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password,omitempty"`
	Database string `json:"database"`
	TLS      bool   `json:"tls"`
	Protocol string `json:"protocol,omitempty"`
	SASL     string `json:"sasl,omitempty"`
	Writable bool   `json:"writable"`
}

type source struct {
	memberMetrics liveSampler
	Info          info
	live          liveSampler
	workbench     liveWorkbench
	db            *sql.DB
	writer        *sql.DB // Separate write handle for the isolated sync demo.
	endpoint      string
	identity      string
	cache         *redis.Client
	kafkaRaw      *kgo.Client
	kafka         *kadm.Client
	es            *esClient
	mongo         *mongoConn
	rabbit        *rabbitConn
	rocket        *rocketConn
	dial          []kgo.Opt
	confirmMu     sync.Mutex
	pending       map[string]challenge
}

func (s *source) close() {
	if s.db != nil {
		_ = s.db.Close()
	}
	if s.writer != nil {
		_ = s.writer.Close()
	}
	if s.cache != nil {
		_ = s.cache.Close()
	}
	if s.kafkaRaw != nil {
		s.kafkaRaw.Close()
	}
	if s.es != nil {
		s.es.close()
	}
	if s.mongo != nil {
		s.mongo.close()
	}
	if s.rabbit != nil {
		s.rabbit.close()
	}
	if s.rocket != nil {
		s.rocket.close()
	}
}

type hub struct {
	access      accessConfig
	team        *teamService
	automation  *automationService
	changes     *changeService
	performance *performanceService
	profiles    *profileRegistry
	mu          sync.RWMutex
	sources     []*source
	jobs        *syncService
	backups     *backupService
	inspection  *inspectionService
	alerts      *alertService
}

func newHub() (*hub, error) {
	h := &hub{}
	for _, name := range []string{"shop_demo", "ops_demo"} {
		s, err := createDemo(name)
		if err != nil {
			h.close()
			return nil, err
		}
		h.sources = append(h.sources, s)
	}
	target, err := newSyncDemo(h.sources)
	if err != nil {
		h.close()
		return nil, err
	}
	h.sources = append(h.sources, target)
	return h, nil
}
func (h *hub) list() []info {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var list []info
	for _, s := range h.sources {
		list = append(list, s.Info)
	}
	return list
}
func (h *hub) get(id string) *source {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, s := range h.sources {
		if s.Info.ID == id {
			return s
		}
	}
	return nil
}
func (h *hub) close() {
	if h.team != nil {
		defer h.team.db.Close()
	}
	if h.automation != nil {
		h.automation.stop()
	}
	if h.profiles != nil {
		h.profiles.stop()
	}
	if h.performance != nil {
		h.performance.stop()
	}
	if h.alerts != nil {
		h.alerts.stop()
	}
	if h.inspection != nil {
		h.inspection.stop()
	}
	if h.backups != nil {
		h.backups.stop()
	}
	if h.jobs != nil {
		h.jobs.stop()
	}
	for _, s := range h.sources {
		s.close()
	}
}
func (h *hub) add(s *source) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.sources) >= 32 {
		return errors.New("连接数已达上限，请先断开不使用的连接")
	}
	for _, existing := range h.sources {
		if strings.EqualFold(existing.Info.Name, s.Info.Name) {
			return errors.New("连接名已存在")
		}
	}
	h.sources = append(h.sources, s)
	return nil
}
func (h *hub) remove(id string) error {
	h.mu.Lock()
	for i, s := range h.sources {
		if s.Info.ID == id && !s.Info.Demo {
			h.sources = append(h.sources[:i], h.sources[i+1:]...)
			h.mu.Unlock()
			if h.automation != nil {
				h.automation.disconnect(id)
			}
			if h.alerts != nil {
				h.alerts.disconnect(id)
			}
			s.close()
			return nil
		}
	}
	h.mu.Unlock()
	return errors.New("连接不存在或为内置示例")
}

func (c *config) normalize() error {
	return c.normalizeConfig(false)
}

// Profiles may defer a required password until the operator connects. Every
// live connection, including a test or startup probe, uses normalize instead.
func (c *config) normalizeConfig(deferPassword bool) error {
	c.Name = strings.TrimSpace(c.Name)
	c.Host = strings.TrimSpace(c.Host)
	if c.Name == "" || len([]rune(c.Name)) > 48 {
		return errors.New("连接名需为 1–48 个字符")
	}
	if c.Host == "" || len(c.Host) > 253 || strings.ContainsAny(c.Host, "/\\@?#, \t\n\r%") || (strings.Contains(c.Host, ":") && net.ParseIP(c.Host) == nil) || c.Port < 1 || c.Port > 65535 {
		return errors.New("请检查主机名和端口")
	}
	if !slices.Contains([]string{"mysql", "postgres", "redis", "clickhouse", "kafka", "doris", "elasticsearch", "mongodb", "rabbitmq", "rocketmq"}, c.Kind) {
		return errors.New("不支持的数据库类型")
	}
	if len(c.User) > 256 || len(c.Database) > 256 || len(c.Password) > 8192 || strings.ContainsAny(c.Name+c.User+c.Database, "\r\n\x00") {
		return errors.New("连接参数长度或格式无效")
	}
	missingPassword := c.Password == "" && !deferPassword
	incompletePair := (c.User == "" && c.Password != "") || (c.User != "" && missingPassword)
	if c.Kind == "kafka" {
		c.Database = ""
		c.SASL = strings.ToLower(strings.TrimSpace(c.SASL))
		if c.SASL == "" {
			c.SASL = "none"
		}
		if c.SASL != "none" && c.SASL != "plain" && c.SASL != "scram-sha-256" && c.SASL != "scram-sha-512" {
			return errors.New("Kafka SASL 认证方式仅支持 none、plain、scram-sha-256 或 scram-sha-512")
		}
		if c.SASL == "none" {
			c.User, c.Password = "", ""
		} else if c.User == "" || missingPassword {
			return errors.New("启用 Kafka SASL 认证时请填写用户名和密码")
		}
	} else {
		c.SASL = ""
		if c.Kind != "redis" && c.Kind != "elasticsearch" && c.Kind != "mongodb" && c.Kind != "rabbitmq" && c.Kind != "rocketmq" && (c.User == "" || c.Database == "") {
			return errors.New("请输入用户名和数据库名")
		}
	}
	if c.Kind == "redis" {
		index, err := strconv.Atoi(c.Database)
		if err != nil || index < 0 {
			return errors.New("Redis DB 必须为非负整数")
		}
	}
	if c.Kind == "clickhouse" {
		c.Protocol = strings.ToLower(strings.TrimSpace(c.Protocol))
		if c.Protocol == "" {
			if c.Port == 8123 || c.Port == 8443 {
				c.Protocol = "http"
			} else {
				c.Protocol = "native"
			}
		}
		if c.Protocol != "native" && c.Protocol != "http" {
			return errors.New("ClickHouse 连接协议仅支持 native 或 http")
		}
	} else {
		c.Protocol = ""
	}
	if c.Kind == "elasticsearch" {
		c.Database = strings.TrimSpace(c.Database)
		if incompletePair {
			return errors.New("Elasticsearch 请同时填写用户名和密码，或都留空使用无认证接入")
		}
		if c.Database != "" {
			if err := validElasticsearchIndex(c.Database); err != nil {
				return errors.New("Elasticsearch 默认索引或索引模式只能包含字母、数字、点、下划线、星号和连字符，长度 1–256")
			}
		}
		if c.Writable {
			return errors.New("Elasticsearch 当前仅支持只读接入，不支持写入与变更工单")
		}
	}
	if c.Kind == "mongodb" {
		c.Database = strings.TrimSpace(c.Database)
		if incompletePair {
			return errors.New("MongoDB 请同时填写用户名和密码，或都留空使用无认证接入")
		}
		if c.Writable {
			return errors.New("MongoDB 当前仅支持只读接入，不支持写入与变更工单")
		}
	}
	if c.Kind == "rabbitmq" {
		c.Database = strings.TrimSpace(c.Database)
		if c.User == "" || missingPassword {
			return errors.New("RabbitMQ 管理接口需要用户名和密码")
		}
		if c.Database == "" {
			c.Database = "/"
		}
		if c.Writable {
			return errors.New("RabbitMQ 当前仅支持只读接入，不支持写入与变更工单")
		}
	}
	if c.Kind == "rocketmq" {
		c.Database = strings.TrimSpace(c.Database)
		if incompletePair {
			return errors.New("RocketMQ 请同时填写 AccessKey 和 SecretKey，或都留空使用无认证接入")
		}
		if c.Writable {
			return errors.New("RocketMQ 当前仅支持只读接入，不支持写入与变更工单")
		}
	}
	return nil
}
func endpointKey(c config) string {
	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	database := c.Database
	if c.Kind == "kafka" {
		database = ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(c.Kind+"\x00"+strings.ToLower(addr)+"\x00"+database)))
}

func connectionIdentity(c config) string {
	raw := endpointKey(c) + "\x00" + c.User + "\x00" + strconv.FormatBool(c.TLS)
	if c.SASL != "" {
		raw += "\x00" + c.SASL
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
}
func openSource(ctx context.Context, c config) (*source, error) {
	if err := c.normalize(); err != nil {
		return nil, err
	}
	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	s := &source{Info: info{ID: rand.Text(), Name: c.Name, Kind: c.Kind, Database: c.Database, Writable: c.Writable, TLS: c.TLS, Protocol: c.Protocol, SASL: c.SASL}}
	s.endpoint = endpointKey(c)
	s.identity = connectionIdentity(c)
	switch c.Kind {
	case "mysql":
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = c.User, c.Password, "tcp", addr, c.Database
		cfg.Timeout = 6 * time.Second
		if c.TLS {
			cfg.TLS = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
		}
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			return nil, errors.New("MySQL 连接参数有误")
		}
		s.db = sql.OpenDB(connector)
	case "doris":
		// SelectDB / Doris speaks the MySQL wire protocol. Writable connections
		// still require the approved change-ticket path for DML; read-only
		// connections remain enforced by eligibleChange.
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = c.User, c.Password, "tcp", addr, c.Database
		cfg.Timeout = 6 * time.Second
		if c.TLS {
			cfg.TLS = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
		}
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			return nil, errors.New("SelectDB / Doris 连接参数有误")
		}
		s.db = sql.OpenDB(connector)
	case "postgres":
		mode := "disable"
		if c.TLS {
			mode = "verify-full"
		}
		// Never interpolate user input into a DSN. Disable implicit alternate hosts.
		u := url.URL{Scheme: "postgres", Host: addr, User: url.User(c.User), Path: "/" + c.Database, RawQuery: "sslmode=" + mode + "&connect_timeout=6"}
		cfg, err := pgx.ParseConfig(u.String())
		if err != nil {
			return nil, errors.New("PostgreSQL 连接参数有误")
		}
		cfg.Password = c.Password
		cfg.Host, cfg.Port, cfg.Database, cfg.User = c.Host, uint16(c.Port), c.Database, c.User
		cfg.Fallbacks = nil
		cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
		s.db = stdlib.OpenDB(*cfg)
	case "redis":
		index, _ := strconv.Atoi(c.Database)
		opts := &redis.Options{Addr: addr, Username: c.User, Password: c.Password, DB: index, Protocol: 2, MaxRetries: -1, DialTimeout: 5 * time.Second, ReadTimeout: 60 * time.Second, ContextTimeoutEnabled: true, PoolSize: 4, DisableIdentity: true}
		if c.TLS {
			opts.TLSConfig = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
		}
		s.cache = redis.NewClient(opts)
	case "clickhouse":
		opts := &clickhouse.Options{
			Protocol:        clickhouse.Native,
			Addr:            []string{addr},
			Auth:            clickhouse.Auth{Database: c.Database, Username: c.User, Password: c.Password},
			DialTimeout:     6 * time.Second,
			ReadTimeout:     60 * time.Second,
			MaxOpenConns:    4,
			MaxIdleConns:    2,
			ConnMaxLifetime: 10 * time.Minute,
		}
		if c.Protocol == "http" {
			opts.Protocol = clickhouse.HTTP
		}
		if c.TLS {
			opts.TLS = &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
		}
		s.db = clickhouse.OpenDB(opts)
	case "kafka":
		opts, err := kafkaClientOpts(c)
		if err != nil {
			return nil, err
		}
		s.dial = opts
		cl, err := kgo.NewClient(append(slices.Clone(opts), kgo.ClientID("datadeck"))...)
		if err != nil {
			return nil, errors.New("Kafka 连接参数有误")
		}
		s.kafkaRaw = cl
		s.kafka = kadm.NewClient(cl)
	case "elasticsearch":
		s.es = newESClient(c)
	case "mongodb":
		conn, err := newMongoConn(c)
		if err != nil {
			return nil, err
		}
		s.mongo = conn
	case "rabbitmq":
		conn, err := newRabbitConn(c)
		if err != nil {
			return nil, err
		}
		s.rabbit = conn
	case "rocketmq":
		conn, err := newRocketConn(c)
		if err != nil {
			return nil, err
		}
		s.rocket = conn
	default:
		return nil, errors.New("不支持的数据库类型")
	}
	var err error
	if s.kafka != nil {
		err = s.kafkaRaw.Ping(ctx)
	} else if s.mongo != nil {
		err = s.mongo.ping(ctx)
	} else if s.rabbit != nil {
		err = s.rabbit.ping(ctx)
	} else if s.rocket != nil {
		err = s.rocket.ping(ctx)
	} else if s.db != nil {
		s.db.SetMaxOpenConns(4)
		s.db.SetMaxIdleConns(2)
		s.db.SetConnMaxLifetime(10 * time.Minute)
		err = s.db.PingContext(ctx)
	} else if s.es != nil {
		err = s.es.ping(ctx)
	} else {
		err = s.cache.Ping(ctx).Err()
	}
	if err != nil {
		s.close()
		if s.Info.Kind == "elasticsearch" {
			return nil, esConnectError(err)
		}
		if s.Info.Kind == "mongodb" {
			return nil, errors.New("无法连接 MongoDB，请检查地址、账号、密码、认证库与 TLS 配置")
		}
		if s.Info.Kind == "rabbitmq" {
			return nil, errors.New("无法连接 RabbitMQ 管理接口，请检查地址、账号、密码、vhost 与 TLS 配置")
		}
		if s.Info.Kind == "rocketmq" {
			return nil, errors.New("无法连接 RocketMQ NameServer，请检查地址、认证配置与网络")
		}
		var network *net.OpError
		if errors.As(err, &network) {
			return nil, errors.New("无法连接数据库，请检查网络、主机和端口")
		}
		if s.Info.Kind == "kafka" {
			return nil, errors.New("连接失败，请检查 Broker 地址、SASL 认证与 TLS 配置")
		}
		return nil, errors.New("连接失败，请检查账号、密码、库名和 TLS 配置")
	}
	return s, nil
}

type table struct {
	Name      string  `json:"name"`
	Namespace string  `json:"namespace"`
	View      bool    `json:"view"`
	Fields    []field `json:"fields"`
	Engine    string  `json:"engine,omitempty"`
}
type field struct {
	Name      string `json:"name"`
	Type      string `json:"type"`
	Primary   bool   `json:"primary,omitempty"`
	Generated bool   `json:"generated,omitempty"`
}

func (s *source) schema(ctx context.Context) ([]table, error) {
	if s.Info.Kind == "mongodb" {
		return s.mongoSchema(ctx)
	}
	if s.Info.Kind == "rabbitmq" {
		return s.rabbitSchema(ctx)
	}
	if s.Info.Kind == "rocketmq" {
		return s.rocketSchema(ctx)
	}
	if s.Info.Kind == "kafka" {
		return s.kafkaSchema(ctx)
	}
	if s.Info.Kind == "elasticsearch" {
		return s.esSchema(ctx)
	}
	var stmt string
	switch s.Info.Kind {
	case "sqlite":
		stmt = `SELECT '', m.name, m.type='view', p.name, p.type, p.pk>0, false, 'sqlite' FROM sqlite_master m JOIN pragma_table_info(m.name) p WHERE m.type IN ('table','view') AND m.name NOT LIKE 'sqlite_%' ORDER BY m.type,m.name,p.cid`
	case "mysql":
		stmt = `SELECT '',t.table_name,t.table_type='VIEW',c.column_name,c.column_type,
		EXISTS (SELECT 1 FROM information_schema.statistics i WHERE i.table_schema=c.table_schema AND i.table_name=c.table_name
			AND i.index_name='PRIMARY' AND i.column_name=c.column_name),
		coalesce(c.generation_expression,'')<>'',coalesce(t.engine,'') FROM information_schema.tables t JOIN information_schema.columns c ON t.table_schema=c.table_schema AND t.table_name=c.table_name WHERE t.table_schema=DATABASE() ORDER BY t.table_name,c.ordinal_position LIMIT 20001`
	case "postgres":
		stmt = `SELECT t.table_schema,t.table_name,t.table_type='VIEW',c.column_name,c.data_type,
		EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid=rel.oid AND i.indisprimary
			AND att.attnum=ANY((i.indkey::smallint[])[0:i.indnkeyatts-1])),
		c.is_generated='ALWAYS' OR c.identity_generation IS NOT DISTINCT FROM 'ALWAYS',rel.relkind::text
		FROM information_schema.tables t JOIN information_schema.columns c USING(table_schema,table_name)
		JOIN pg_catalog.pg_namespace ns ON ns.nspname=t.table_schema
		JOIN pg_catalog.pg_class rel ON rel.relnamespace=ns.oid AND rel.relname=t.table_name
		JOIN pg_catalog.pg_attribute att ON att.attrelid=rel.oid AND att.attname=c.column_name
		WHERE t.table_schema NOT IN ('pg_catalog','information_schema') ORDER BY t.table_schema,t.table_name,c.ordinal_position LIMIT 20001`
	case "clickhouse":
		stmt = `SELECT '',t.name,t.engine IN ('View','MaterializedView','LiveView','WindowView'),c.name,c.type,
		c.is_in_primary_key > 0,c.default_kind IN ('MATERIALIZED','ALIAS','EPHEMERAL'),t.engine
		FROM system.tables t JOIN system.columns c ON t.database=c.database AND t.name=c.table
		WHERE t.database=currentDatabase() AND t.name NOT LIKE '.inner%' ORDER BY t.name,c.position LIMIT 20001`
	case "doris":
		// COLUMN_KEY is 'UNI' for Unique Key columns. Doris does not expose
		// generated-column expressions in information_schema, so the flag
		// stays false instead of guessing from EXTRA.
		stmt = `SELECT '',t.table_name,t.table_type='VIEW',c.column_name,c.column_type,
		c.column_key='UNI',false,coalesce(t.engine,'') FROM information_schema.tables t
		JOIN information_schema.columns c ON t.table_schema=c.table_schema AND t.table_name=c.table_name
		WHERE t.table_schema=DATABASE() ORDER BY t.table_name,c.ordinal_position LIMIT 20001`
	default:
		return []table{}, nil
	}
	rows, err := s.db.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	data := []table{}
	for i := 0; rows.Next(); i++ {
		if i >= 20000 {
			return nil, errors.New("字段超过 20000 个，已停止加载结构，仍可手动执行 SQL")
		}
		var t table
		var f field
		if err = rows.Scan(&t.Namespace, &t.Name, &t.View, &f.Name, &f.Type, &f.Primary, &f.Generated, &t.Engine); err != nil {
			return nil, err
		}
		n := len(data)
		if n == 0 || data[n-1].Name != t.Name || data[n-1].Namespace != t.Namespace {
			data = append(data, t)
		}
		last := &data[len(data)-1]
		last.Fields = append(last.Fields, f)
	}
	return data, rows.Err()
}
