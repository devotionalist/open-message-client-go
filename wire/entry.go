package wire

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

const (
	entryHeaderMagic      = 0x4F4D4831 // OMH1
	entryBatchMagic       = 0x4F4D4231 // OMB1
	entryBatchHeaderMagic = 0x4F4D4232 // OMB2
)

// StoredMessage is one business message unpacked from a ledger entry.
type StoredMessage struct {
	Header  MessageHeader
	Payload []byte
}

// MessageHeader is the persisted per-message header inside OMH1 / OMB2.
type MessageHeader struct {
	PartitionKey string
	OrderingKey  string
	Properties   map[string]string
}

// IsPackedBatchPayload reports whether payload starts with OMB1 / OMB2 magic.
func IsPackedBatchPayload(payload []byte) bool {
	if len(payload) < 4 {
		return false
	}
	magic := binary.BigEndian.Uint32(payload[0:4])
	return magic == entryBatchMagic || magic == entryBatchHeaderMagic
}

// UnpackStoredEntry decodes a ledger entry into one or more stored messages.
//
// Steps:
// 1. OMH1 → one headed message.
// 2. OMB2 → N headed messages.
// 3. OMB1 → N empty-header messages.
// 4. Otherwise the whole payload is one empty-header message.
func UnpackStoredEntry(payload []byte) ([]StoredMessage, error) {
	if len(payload) >= 4 {
		magic := binary.BigEndian.Uint32(payload[0:4])
		switch magic {
		case entryHeaderMagic:
			m, err := unpackOMH1(payload)
			if err != nil {
				return nil, err
			}
			return []StoredMessage{m}, nil
		case entryBatchHeaderMagic:
			return unpackOMB2(payload)
		case entryBatchMagic:
			return unpackOMB1(payload)
		}
	}
	return []StoredMessage{{Payload: append([]byte(nil), payload...)}}, nil
}

func unpackOMB1(payload []byte) ([]StoredMessage, error) {
	if len(payload) < 8 {
		return nil, fmt.Errorf("OMB1 entry too short")
	}
	n := int(binary.BigEndian.Uint32(payload[4:8]))
	if n == 0 {
		return nil, fmt.Errorf("OMB1 num_messages is 0")
	}
	off := 8
	out := make([]StoredMessage, 0, n)
	for i := 0; i < n; i++ {
		if off+4 > len(payload) {
			return nil, fmt.Errorf("OMB1 truncated length at %d", i)
		}
		ln := int(binary.BigEndian.Uint32(payload[off : off+4]))
		off += 4
		if off+ln > len(payload) {
			return nil, fmt.Errorf("OMB1 truncated body at %d", i)
		}
		out = append(out, StoredMessage{Payload: append([]byte(nil), payload[off:off+ln]...)})
		off += ln
	}
	if off != len(payload) {
		return nil, fmt.Errorf("OMB1 trailing bytes")
	}
	return out, nil
}

func unpackOMH1(payload []byte) (StoredMessage, error) {
	if len(payload) < 12 {
		return StoredMessage{}, fmt.Errorf("OMH1 entry too short")
	}
	headerLen := int(binary.BigEndian.Uint32(payload[4:8]))
	headerEnd := 8 + headerLen
	if headerEnd+4 > len(payload) {
		return StoredMessage{}, fmt.Errorf("OMH1 truncated header")
	}
	bodyLen := int(binary.BigEndian.Uint32(payload[headerEnd : headerEnd+4]))
	bodyOff := headerEnd + 4
	if bodyOff+bodyLen != len(payload) {
		return StoredMessage{}, fmt.Errorf("OMH1 trailing or short payload")
	}
	h, err := parseHeaderJSON(payload[8:headerEnd])
	if err != nil {
		return StoredMessage{}, err
	}
	return StoredMessage{Header: h, Payload: append([]byte(nil), payload[bodyOff:bodyOff+bodyLen]...)}, nil
}

func unpackOMB2(payload []byte) ([]StoredMessage, error) {
	if len(payload) < 8 {
		return nil, fmt.Errorf("OMB2 entry too short")
	}
	n := int(binary.BigEndian.Uint32(payload[4:8]))
	if n == 0 {
		return nil, fmt.Errorf("OMB2 num_messages is 0")
	}
	off := 8
	out := make([]StoredMessage, 0, n)
	for i := 0; i < n; i++ {
		if off+4 > len(payload) {
			return nil, fmt.Errorf("OMB2 truncated header length at %d", i)
		}
		headerLen := int(binary.BigEndian.Uint32(payload[off : off+4]))
		off += 4
		if off+headerLen+4 > len(payload) {
			return nil, fmt.Errorf("OMB2 truncated header at %d", i)
		}
		h, err := parseHeaderJSON(payload[off : off+headerLen])
		if err != nil {
			return nil, err
		}
		off += headerLen
		bodyLen := int(binary.BigEndian.Uint32(payload[off : off+4]))
		off += 4
		if off+bodyLen > len(payload) {
			return nil, fmt.Errorf("OMB2 truncated payload at %d", i)
		}
		out = append(out, StoredMessage{
			Header:  h,
			Payload: append([]byte(nil), payload[off:off+bodyLen]...),
		})
		off += bodyLen
	}
	if off != len(payload) {
		return nil, fmt.Errorf("OMB2 trailing %d bytes after %d messages", len(payload)-off, n)
	}
	return out, nil
}

func parseHeaderJSON(b []byte) (MessageHeader, error) {
	var raw struct {
		PartitionKey string            `json:"partitionKey"`
		OrderingKey  string            `json:"orderingKey"`
		Properties   map[string]string `json:"properties"`
	}
	if len(b) == 0 {
		return MessageHeader{}, nil
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return MessageHeader{}, err
	}
	return MessageHeader{
		PartitionKey: raw.PartitionKey,
		OrderingKey:  raw.OrderingKey,
		Properties:   raw.Properties,
	}, nil
}
