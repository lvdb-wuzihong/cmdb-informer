package publisher

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/cmdb-informer/cmdb-informer/internal/message"
)

// KafkaPublisher Kafka 发布者
// 按集群分 topic（对齐 BingOps 规范：k8s-events-{cluster_id}），
// 异步批量发送（batch_size）+ 定时批量投递（flush_interval）
type KafkaPublisher struct {
	topicPrefix string
	writer      *kafka.Writer
	published   atomic.Int64
	failed      atomic.Int64
}

// NewKafkaPublisher 创建 Kafka 发布者
// brokers: Kafka broker 地址列表；batchSize: 批量大小；flushInterval: 最大批量投递间隔
func NewKafkaPublisher(brokers []string, topicPrefix string, batchSize int, flushInterval time.Duration) (*KafkaPublisher, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("message_queue.brokers 未配置，无法启动 Kafka 发布者")
	}
	if batchSize <= 0 {
		batchSize = 100
	}
	if flushInterval <= 0 {
		flushInterval = time.Second
	}

	p := &KafkaPublisher{topicPrefix: topicPrefix}

	p.writer = &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    batchSize,
		BatchTimeout: flushInterval,
		Async:        true, // 异步入队，由批量机制投递，Publish 不阻塞
		Completion: func(msgs []kafka.Message, err error) {
			if err != nil {
				p.failed.Add(int64(len(msgs)))
				slog.Error("Kafka 批量投递失败",
					"error", err,
					"count", len(msgs),
				)
			}
		},
		ErrorLogger: slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
	}

	slog.Info("使用 Kafka 发布者",
		"brokers", brokers,
		"topic_prefix", topicPrefix,
		"batch_size", batchSize,
		"flush_interval", flushInterval.String(),
	)

	return p, nil
}

// Publish 发布消息到 Kafka（异步入队，按批量策略投递）
// Topic = {topic_prefix}-{cluster_id}；Key = {cluster_id}/{namespace}/{name}，
// 保证同一资源的事件落入同一分区，消费端按分区顺序处理
func (p *KafkaPublisher) Publish(msg message.MQMessage) error {
	topic := p.topicPrefix + "-" + msg.ClusterID

	data, err := json.Marshal(msg)
	if err != nil {
		slog.Error("序列化消息失败",
			"error", err,
			"cluster_id", msg.ClusterID,
			"resource_type", msg.ResourceType,
		)
		return err
	}

	key := msg.ClusterID + "/" + msg.Resource.Namespace + "/" + msg.Resource.Name

	// Async 模式下 WriteMessages 仅入队后立即返回，投递结果走 Completion 回调
	if err := p.writer.WriteMessages(context.Background(), kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
	}); err != nil {
		p.failed.Add(1)
		slog.Error("发布消息到 Kafka 失败",
			"error", err,
			"topic", topic,
			"message_id", msg.MessageID,
			"resource_type", msg.ResourceType,
			"resource_name", msg.Resource.Name,
		)
		return err
	}

	p.published.Add(1)
	slog.Debug("消息已入队",
		"topic", topic,
		"message_id", msg.MessageID,
		"sync_type", msg.SyncType,
		"event_type", msg.EventType,
		"resource_type", msg.ResourceType,
		"resource_name", msg.Resource.Name,
	)
	return nil
}

// Close 关闭发布者（等待队列中未发送的批量消息投递完成）
func (p *KafkaPublisher) Close() error {
	err := p.writer.Close()
	slog.Info("Kafka 发布者已关闭",
		"published", p.published.Load(),
		"failed", p.failed.Load(),
	)
	return err
}
