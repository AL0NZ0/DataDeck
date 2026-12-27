package main

import (
	"context"
	"crypto/sha256"
	"math"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Nil measurements are unavailable. Neither the raw replies nor command
// errors (which may include filters and addresses) leave this collector.
type mongoSample struct {
	current, capacity  *int64
	qps                *uint64
	uptime             uint64
	epoch              string
	active, slow       *int
	sessions           []liveSession
	collections, bytes *int64
	standalone         bool
	replicaIssue       string
	members, primaries int
	primaryID          *int64
	lag                *float64
}

const (
	mongoStatusIssue   = "无法取得有效的 serverStatus 连接统计"
	mongoOpsIssue      = "currentOp 操作列表缺失或格式异常"
	mongoDurationIssue = "部分运行中操作缺少有效时长，无法统计慢操作"
	mongoSizeIssue     = "无法取得完整的 dbStats 数据与索引大小"
	mongoLagIssue      = "无法计算复制延迟，请检查主从节点状态及 optimeDate 是否完整"
)

// Keep the requests sequential so currentOp never counts concurrent commands
// from the same sample. The parent deadline always wins over a section timeout.
func collectMongoSample(ctx context.Context, run func(context.Context, bson.D) (bson.D, error), interactive bool) mongoSample {
	read := func(command bson.D) (bson.D, error) {
		q, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		if err := q.Err(); err != nil {
			return nil, err
		}
		doc, err := run(q, command)
		if q.Err() != nil {
			return nil, q.Err()
		}
		return doc, err
	}
	var s mongoSample
	if doc, err := read(bson.D{{Key: "serverStatus", Value: 1}}); err == nil {
		s.serverStatus(doc)
	}
	if doc, err := read(bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}); err == nil {
		s.currentOp(doc, interactive)
	}
	if doc, err := read(bson.D{{Key: "dbStats", Value: 1}}); err == nil {
		s.dbStats(doc)
	}
	doc, err := read(bson.D{{Key: "replSetGetStatus", Value: 1}})
	switch {
	case err == nil:
		s.replication(doc)
	case mongoIsNoReplSet(err):
		s.standalone = true
	default:
		s.replicaIssue = mongoExecError(err, "无法读取副本集状态，请检查权限和采集超时").Error()
	}
	return s
}

func (m *mongoConn) sampleCommand(ctx context.Context, command bson.D) (bson.D, error) {
	db := m.admin()
	if command[0].Key == "dbStats" {
		db = m.database()
	}
	var doc bson.D
	err := db.RunCommand(ctx, command).Decode(&doc)
	return doc, err
}

func (s *mongoSample) serverStatus(doc bson.D) {
	raw, _ := mongoLookup(doc, "connections")
	conns, _ := mongoAsDoc(raw)
	if n, ok := mongoIntField(conns, "current"); ok && n >= 0 {
		s.current = &n
		if avail, ok := mongoIntField(conns, "available"); ok && avail >= 0 && avail <= math.MaxInt64-n {
			s.capacity = new(n + avail)
		}
	}
	if uptime, ok := mongoIntField(doc, "uptime"); ok && uptime >= 0 {
		s.uptime = uint64(uptime)
	}
	if pid, ok := mongoIntField(doc, "pid"); ok && pid >= 0 {
		s.epoch = strconv.FormatInt(pid, 10)
	} else if host := mongoStringField(doc, "host"); host != "" {
		// Keep the host fallback for counter resets without retaining its address.
		id := sha256.Sum256([]byte(host))
		s.epoch = string(id[:])
	}

	// A changing subset of operation counters produces false QPS spikes.
	raw, _ = mongoLookup(doc, "opcounters")
	counters, _ := mongoAsDoc(raw)
	var total uint64
	for _, key := range []string{"query", "getmore", "insert", "update", "delete", "command"} {
		n, ok := mongoIntField(counters, key)
		if !ok || n < 0 || uint64(n) > math.MaxUint64-total {
			return
		}
		total += uint64(n)
	}
	s.qps = &total
}

func (s *mongoSample) currentOp(doc bson.D, interactive bool) {
	raw, _ := mongoLookup(doc, "inprog")
	ops, ok := mongoAsArray(raw)
	if !ok {
		return
	}
	var active, slow int
	var sessions []liveSession
	timed := true
	for _, item := range ops {
		op, ok := mongoAsDoc(item)
		if !ok || len(op) == 0 {
			return
		}
		if raw, present := mongoLookup(op, "active"); present {
			if _, valid := raw.(bool); !valid {
				return
			}
		}
		if !mongoOpActive(op) {
			continue
		}
		active++
		seconds, ok := mongoRunningSeconds(op)
		if !ok {
			timed = false
			continue
		}
		if seconds >= 5 {
			slow++
		}
		if interactive {
			id := mongoOpID(op)
			if id == "" {
				id = "op-" + strconv.Itoa(active)
			}
			state := mongoStringField(op, "op")
			if state == "" {
				state = mongoStringField(op, "type")
			}
			sessions = append(sessions, liveSession{
				ID: id, State: mongoSafeText(state, 32), Wait: mongoOpWait(op),
				Seconds: seconds, SQL: mongoOpLabel(op),
			})
		}
	}
	s.sessions = sessions
	s.active = &active
	if timed {
		s.slow = &slow
	}
}

func mongoRunningSeconds(op bson.D) (float64, bool) {
	if n, ok := mongoIntField(op, "secs_running"); ok && n >= 0 {
		return float64(n), true
	}
	if n, ok := mongoIntField(op, "microsecs_running"); ok && n >= 0 {
		return float64(n) / 1e6, true
	}
	return 0, false
}

func (s *mongoSample) dbStats(doc bson.D) {
	if n, ok := mongoIntField(doc, "collections"); ok && n >= 0 {
		s.collections = &n
	}
	data, okData := mongoIntField(doc, "dataSize")
	index, okIndex := mongoIntField(doc, "indexSize")
	if okData && okIndex && data >= 0 && index >= 0 && index <= math.MaxInt64-data {
		s.bytes = new(data + index)
	}
}

func (s *mongoSample) replication(doc bson.D) {
	raw, _ := mongoLookup(doc, "members")
	members, ok := mongoAsArray(raw)
	if !ok || len(members) == 0 {
		s.replicaIssue = "副本集状态缺少成员列表"
		return
	}
	primary := mongoStringField(doc, "primary")
	seen := map[int64]bool{}
	for _, item := range members {
		member, ok := mongoAsDoc(item)
		state := mongoStringField(member, "stateStr")
		if state == "" && primary != "" && primary == mongoStringField(member, "name") {
			state = "PRIMARY"
		}
		if !ok || state == "" {
			s.replicaIssue = "副本集成员状态不完整"
			return
		}
		id, valid := mongoIntField(member, "_id")
		if valid && id >= 0 {
			if seen[id] {
				s.replicaIssue = "副本集成员编号重复"
				return
			}
			seen[id] = true
		}
		if state == "PRIMARY" {
			s.primaries++
			if valid && id >= 0 {
				s.primaryID = &id
			}
		}
	}
	s.members = len(members)
	if lag, ok := mongoReplicationLag(doc); ok {
		s.lag = &lag
	}
}
