package kafka

import (
	"context"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// DLQRecord — данные исходного сообщения, которое не удалось обработать.
type DLQRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []kgo.RecordHeader
}

// PublishDLQ отправляет исходное сообщение в DLQ-топик без изменения тела,
// добавляя диагностические заголовки из ТЗ п. 5.5.
func (p *Producer) PublishDLQ(ctx context.Context, dlqTopic string, orig DLQRecord, reason string, cause error) error {
	headers := make([]kgo.RecordHeader, 0, len(orig.Headers)+6)
	headers = append(headers, orig.Headers...)

	errMsg := ""
	if cause != nil {
		errMsg = cause.Error()
	}
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(errMsg)},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(orig.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(orig.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(orig.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(p.now().UTC().Format(time.RFC3339Nano))},
	)

	rec := &kgo.Record{
		Topic:   dlqTopic,
		Key:     orig.Key,
		Value:   orig.Value,
		Headers: headers,
	}
	return p.ProduceRaw(ctx, rec)
}
