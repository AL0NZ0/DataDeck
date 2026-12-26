package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"github.com/twmb/franz-go/pkg/kadm"
	"math"
)

func kafkaScopeSamples(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	// Explicit group IDs only: an empty list means all groups in kadm.
	if len(scopes) == 0 || src.kafka == nil {
		return nil
	}
	var groups []string
	seen := map[string]bool{}
	for _, a := range scopes {
		if a.Group != "" && !seen[a.Group] {
			seen[a.Group] = true
			groups = append(groups, a.Group)
		}
	}
	if len(groups) == 0 {
		return nil
	}
	results, err := src.kafka.Lag(ctx, groups...)
	if err != nil {
		return nil
	}
	out := make(map[alertScope]scopeReading, len(scopes))
	for _, a := range scopes {
		out[a] = kafkaGroupReading(results[a.Group], a.Topic)
	}
	return out
}

func kafkaGroupReading(g kadm.DescribedGroupLag, topic string) scopeReading {
	missing := scopeReading{Issue: "消费组或 Topic 没有完整的已提交位点，请检查权限与分区状态"}
	if g.Error() != nil || g.State != "Stable" && g.State != "Empty" {
		return missing
	}
	layout, position := sha256.New(), sha256.New()
	var total int64
	count := 0
	for _, m := range g.Lag.Sorted() {
		if topic != "" && m.Topic != topic {
			continue
		}
		if m.Err != nil || m.Lag < 0 || m.Commit.At < 0 || m.End.Offset < m.Commit.At || m.Lag > math.MaxInt64-total {
			return missing
		}
		// The sorted (topic, partition) sequence identifies comparable samples.
		layout.Write(binary.BigEndian.AppendUint32(nil, uint32(len(m.Topic))))
		layout.Write([]byte(m.Topic))
		layout.Write(binary.BigEndian.AppendUint32(nil, uint32(m.Partition)))
		position.Write(binary.BigEndian.AppendUint64(nil, uint64(m.Commit.At)))
		total += m.Lag
		count++
	}
	if count == 0 {
		return missing
	}
	return scopeReading{Values: map[string]float64{"groupLag": float64(total)}, layout: string(layout.Sum(nil)), position: string(position.Sum(nil))}
}
