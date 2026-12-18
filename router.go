package om

import (
	"hash/fnv"
	"strconv"
	"sync/atomic"
	"time"
)

// MessageRoutingMode selects how unkeyed messages map to partitions (Pulsar-aligned).
type MessageRoutingMode int

const (
	// RoundRobinPartition spreads unkeyed messages; keyed messages use hash(key)%N.
	RoundRobinPartition MessageRoutingMode = iota
	// SinglePartition sends all unkeyed messages to one randomly chosen partition;
	// keyed messages still use hash(key)%N.
	SinglePartition
)

// MessageRouter chooses a partition index in [0, numPartitions).
type MessageRouter interface {
	ChoosePartition(key string, numPartitions int) int
}

// RoundRobinRouter mirrors Pulsar RoundRobinPartitionMessageRouterImpl:
// key present → FNV-1a32(key) % N; else batching → sticky by linger window; else atomic RR.
type RoundRobinRouter struct {
	batching          bool
	partitionSwitchMs int64
	startIdx          int32
	rr                atomic.Int32
}

// NewRoundRobinRouter builds a Pulsar-style round-robin router.
// partitionSwitchMs is the sticky window when batching (default 10ms if <=0 and batching).
func NewRoundRobinRouter(batching bool, partitionSwitchMs int64, startIdx int) *RoundRobinRouter {
	if batching && partitionSwitchMs <= 0 {
		partitionSwitchMs = 10
	}
	r := &RoundRobinRouter{
		batching:          batching,
		partitionSwitchMs: partitionSwitchMs,
		startIdx:          int32(startIdx),
	}
	r.rr.Store(int32(startIdx))
	return r
}

// ChoosePartition returns partition index for an optional routing key.
func (r *RoundRobinRouter) ChoosePartition(key string, numPartitions int) int {
	if numPartitions <= 1 {
		return 0
	}
	if key != "" {
		return int(fnv1a32([]byte(key)) % uint32(numPartitions))
	}
	if r.batching {
		ms := time.Now().UnixMilli()
		sw := r.partitionSwitchMs
		if sw < 1 {
			sw = 1
		}
		return int((ms/sw + int64(r.startIdx)) % int64(numPartitions))
	}
	return int(r.rr.Add(1)-1) % numPartitions
}

// SinglePartitionRouter picks one fixed partition for unkeyed traffic.
type SinglePartitionRouter struct {
	fixed int
}

// NewSinglePartitionRouter picks fixed for unkeyed messages (caller passes random in [0,N)).
func NewSinglePartitionRouter(fixed int) *SinglePartitionRouter {
	return &SinglePartitionRouter{fixed: fixed}
}

// ChoosePartition hashes key when present; otherwise returns the fixed partition.
func (r *SinglePartitionRouter) ChoosePartition(key string, numPartitions int) int {
	if numPartitions <= 1 {
		return 0
	}
	if key != "" {
		return int(fnv1a32([]byte(key)) % uint32(numPartitions))
	}
	if r.fixed < 0 {
		return 0
	}
	return r.fixed % numPartitions
}

func fnv1a32(data []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(data)
	return h.Sum32()
}

// partitionTopic builds the physical name for shard i of a logical topic.
func partitionTopic(logical string, i int) string {
	return logical + "-partition-" + strconv.Itoa(i)
}
