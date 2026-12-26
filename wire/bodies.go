package wire

type ConnectBody struct {
	ProtocolVersion uint32 `json:"protocolVersion"`
	ClientVersion   string `json:"clientVersion"`
	AuthToken       string `json:"authToken,omitempty"`
	ProxyToBroker   string `json:"proxyToBroker,omitempty"`
}

type ConnectedBody struct {
	ProtocolVersion uint32 `json:"protocolVersion"`
	MaxMessageSize  uint32 `json:"maxMessageSize"`
	ServerVersion   string `json:"serverVersion"`
}

type LookupBody struct {
	Topic string `json:"topic"`
}

type LookupResponseBody struct {
	Topic     string `json:"topic"`
	BrokerURL string `json:"brokerUrl"`
}

type ProducerBody struct {
	Topic             string `json:"topic"`
	ProducerName      string `json:"producerName"`
	ProducerID        uint64 `json:"producerId"`
	EnableIdempotency bool   `json:"enableIdempotency"`
	InitialSequenceID uint64 `json:"initialSequenceId,omitempty"`
	RequireExisting   bool   `json:"requireExisting,omitempty"`
}

type ProducerSuccessBody struct {
	ProducerID   uint64 `json:"producerId"`
	ProducerName string `json:"producerName"`
}

type SendBody struct {
	ProducerID   uint64            `json:"producerId"`
	SequenceID   uint64            `json:"sequenceId"`
	PartitionKey string            `json:"partitionKey,omitempty"`
	OrderingKey  string            `json:"orderingKey,omitempty"`
	Properties   map[string]string `json:"properties,omitempty"`
}

type SendReceiptBody struct {
	ProducerID uint64 `json:"producerId"`
	SequenceID uint64 `json:"sequenceId"`
	LedgerID   uint64 `json:"ledgerId"`
	EntryID    uint64 `json:"entryId"`
}

type SendErrorBody struct {
	ProducerID uint64    `json:"producerId"`
	SequenceID uint64    `json:"sequenceId"`
	Code       ErrorCode `json:"code"`
	Message    string    `json:"message"`
}

// BatchSendItem is one message descriptor inside BatchSend.messages[].
type BatchSendItem struct {
	SequenceID   uint64            `json:"sequenceId"`
	PayloadLen   uint32            `json:"payloadLen"`
	PartitionKey string            `json:"partitionKey,omitempty"`
	OrderingKey  string            `json:"orderingKey,omitempty"`
	Properties   map[string]string `json:"properties,omitempty"`
}

// BatchSendBody is the BatchSend header body (payload = concatenated message bodies).
type BatchSendBody struct {
	ProducerID        uint64          `json:"producerId"`
	PartitionKey      string          `json:"partitionKey,omitempty"`
	Messages          []BatchSendItem `json:"messages,omitempty"`
	MessagesInPayload bool            `json:"messagesInPayload,omitempty"`
}

// BatchSendResult is one entry in BatchSendReceipt / BatchSendError results[].
type BatchSendResult struct {
	SequenceID uint64 `json:"sequenceId"`
	LedgerID   uint64 `json:"ledgerId"`
	EntryID    uint64 `json:"entryId"`
	BatchIndex uint32 `json:"batchIndex"`
}

type BatchSendReceiptBody struct {
	ProducerID uint64            `json:"producerId"`
	Results    []BatchSendResult `json:"results"`
}

type BatchSendErrorBody struct {
	ProducerID uint64            `json:"producerId"`
	SequenceID uint64            `json:"sequenceId,omitempty"`
	Code       ErrorCode         `json:"code"`
	Message    string            `json:"message"`
	Results    []BatchSendResult `json:"results"`
}

type SubscribeBody struct {
	Topic           string `json:"topic"`
	Subscription    string `json:"subscription"`
	Mode            string `json:"mode"`
	InitialPosition string `json:"initialPosition"`
	ConsumerID      uint64 `json:"consumerId"`
	ConsumerName    string `json:"consumerName,omitempty"`
	RequireExisting bool   `json:"requireExisting,omitempty"`
}

type SubscribeSuccessBody struct {
	ConsumerID uint64 `json:"consumerId"`
}

type FlowBody struct {
	ConsumerID uint64 `json:"consumerId"`
	Permits    int32  `json:"permits"`
}

type MessageBody struct {
	ConsumerID   uint64            `json:"consumerId"`
	LedgerID     uint64            `json:"ledgerId"`
	EntryID      uint64            `json:"entryId"`
	Redelivery   uint32            `json:"redelivery"`
	BatchIndex   *uint32           `json:"batchIndex,omitempty"`
	NumMessages  uint32            `json:"numMessages,omitempty"`
	AckSet       []uint32          `json:"ackSet,omitempty"`
	PartitionKey string            `json:"partitionKey,omitempty"`
	OrderingKey  string            `json:"orderingKey,omitempty"`
	Properties   map[string]string `json:"properties,omitempty"`
}

// AckIndividual is one Shared / Key_Shared individual position.
type AckIndividual struct {
	LedgerID   uint64  `json:"ledgerId"`
	EntryID    int64   `json:"entryId"`
	BatchIndex *uint32 `json:"batchIndex,omitempty"`
}

type AckBody struct {
	ConsumerID uint64 `json:"consumerId"`
	Cumulative *struct {
		LedgerID uint64 `json:"ledgerId"`
		EntryID  int64  `json:"entryId"`
	} `json:"cumulative,omitempty"`
	Individual []AckIndividual `json:"individual,omitempty"`
}

type AckResponseBody struct {
	ConsumerID uint64 `json:"consumerId"`
}

// NackBody negative-acks one MessageID so the Broker redelivers it.
type NackBody struct {
	ConsumerID uint64  `json:"consumerId"`
	LedgerID   uint64  `json:"ledgerId"`
	EntryID    uint64  `json:"entryId"`
	BatchIndex *uint32 `json:"batchIndex,omitempty"`
	Redelivery uint32  `json:"redelivery,omitempty"`
}

type CloseProducerBody struct {
	ProducerID uint64 `json:"producerId"`
}

type CloseConsumerBody struct {
	ConsumerID uint64 `json:"consumerId"`
}
