package wire

import (
	"encoding/binary"
	"testing"
)

func packOMB1(parts ...[]byte) []byte {
	var out []byte
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], entryBatchMagic)
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(parts)))
	out = append(out, hdr[:]...)
	for _, p := range parts {
		var ln [4]byte
		binary.BigEndian.PutUint32(ln[:], uint32(len(p)))
		out = append(out, ln[:]...)
		out = append(out, p...)
	}
	return out
}

func TestUnpackOMB1AndRaw(t *testing.T) {
	packed := packOMB1([]byte("a"), []byte("bb"))
	if !IsPackedBatchPayload(packed) {
		t.Fatal("expected packed magic")
	}
	msgs, err := UnpackStoredEntry(packed)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || string(msgs[0].Payload) != "a" || string(msgs[1].Payload) != "bb" {
		t.Fatalf("unpacked = %#v", msgs)
	}
	raw, err := UnpackStoredEntry([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 1 || string(raw[0].Payload) != "hello" {
		t.Fatalf("raw = %#v", raw)
	}
	if IsPackedBatchPayload([]byte("hello")) {
		t.Fatal("raw payload must not look packed")
	}
}
