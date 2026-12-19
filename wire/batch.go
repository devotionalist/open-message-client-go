package wire

import (
	"encoding/binary"
	"encoding/json"
)

const headerJSONMax = 0xffff

// BatchSendFrame builds a BatchSend header and payload that fit header_len.
//
// Steps:
// 1. Put producerId + messages[] in the header when encoded JSON ≤ 65535; payload is concatenated bodies.
// 2. On overflow, keep producerId + messagesInPayload=true and set payload to
//    meta_len(u32 BE) | messages[] JSON | concatenated bodies.
func BatchSendFrame(producerID uint64, items []BatchSendItem, bodies [][]byte) (Header, []byte, error) {
	if len(items) == 0 || len(items) != len(bodies) {
		return Header{}, nil, ErrInvalidFrame
	}
	var concat []byte
	for i, b := range bodies {
		if int(items[i].PayloadLen) != len(b) {
			return Header{}, nil, ErrInvalidFrame
		}
		concat = append(concat, b...)
	}
	fullBody, err := EncodeBody(BatchSendBody{ProducerID: producerID, Messages: items})
	if err != nil {
		return Header{}, nil, err
	}
	h := Header{Type: TypeBatchSend, Body: fullBody}
	hb, err := json.Marshal(h)
	if err != nil {
		return Header{}, nil, err
	}
	if len(hb) <= headerJSONMax {
		return h, concat, nil
	}
	meta, err := json.Marshal(items)
	if err != nil {
		return Header{}, nil, err
	}
	payload := make([]byte, 4+len(meta)+len(concat))
	binary.BigEndian.PutUint32(payload[0:4], uint32(len(meta)))
	copy(payload[4:], meta)
	copy(payload[4+len(meta):], concat)
	slim, err := EncodeBody(BatchSendBody{ProducerID: producerID, MessagesInPayload: true})
	if err != nil {
		return Header{}, nil, err
	}
	return Header{Type: TypeBatchSend, Body: slim}, payload, nil
}
