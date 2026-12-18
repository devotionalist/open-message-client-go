package om

import (
	"testing"
)

func TestRoundRobinKeySticky(t *testing.T) {
	r := NewRoundRobinRouter(false, 0, 0)
	n := 4
	a := r.ChoosePartition("user-42", n)
	b := r.ChoosePartition("user-42", n)
	if a != b {
		t.Fatalf("same key must map to same partition: %d vs %d", a, b)
	}
	if a < 0 || a >= n {
		t.Fatalf("out of range: %d", a)
	}
}

func TestRoundRobinUnkeyedSpreads(t *testing.T) {
	r := NewRoundRobinRouter(false, 0, 0)
	n := 4
	seen := map[int]int{}
	for i := 0; i < 40; i++ {
		seen[r.ChoosePartition("", n)]++
	}
	if len(seen) < n {
		t.Fatalf("expected all %d partitions hit, got %v", n, seen)
	}
}

func TestSinglePartitionUnkeyedFixed(t *testing.T) {
	r := NewSinglePartitionRouter(2)
	for i := 0; i < 10; i++ {
		if got := r.ChoosePartition("", 4); got != 2 {
			t.Fatalf("want 2 got %d", got)
		}
	}
	// key still hashes
	k := r.ChoosePartition("abc", 4)
	if k < 0 || k >= 4 {
		t.Fatalf("bad key partition %d", k)
	}
}

func TestPartitionTopic(t *testing.T) {
	if got := partitionTopic("public/default/t", 3); got != "public/default/t-partition-3" {
		t.Fatalf("got %q", got)
	}
}

func TestFnvStable(t *testing.T) {
	// Cross-check with om_metadata fnv1a32("hello") = 0x4f9dcad3? compute once.
	h := fnv1a32([]byte("hello"))
	if h == 0 {
		t.Fatal("unexpected zero hash")
	}
	if fnv1a32([]byte("hello")) != h {
		t.Fatal("unstable")
	}
}
