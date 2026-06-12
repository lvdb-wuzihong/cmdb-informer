package publisher

import (
	"encoding/json"
	"log/slog"

	"github.com/cmdb-informer/cmdb-informer/internal/message"
)

// LogPublisher 日志发布者（开发/调试用，将消息打印到标准输出）
type LogPublisher struct {
	topicPrefix string
}

// NewLogPublisher 创建日志发布者
func NewLogPublisher(topicPrefix string) *LogPublisher {
	slog.Info("使用日志发布者（开发模式）", "topic_prefix", topicPrefix)
	return &LogPublisher{
		topicPrefix: topicPrefix,
	}
}

// Publish 发布消息（输出到日志）
func (p *LogPublisher) Publish(msg message.MQMessage) error {
	topic := p.topicPrefix + ".resource." + msg.ResourceType

	data, err := json.Marshal(msg.Resource)
	if err != nil {
		slog.Error("序列化消息失败",
			"error", err,
			"cluster_id", msg.ClusterID,
			"resource_type", msg.ResourceType,
		)
		return err
	}

	slog.Info("发布消息",
		"topic", topic,
		"message_id", msg.MessageID,
		"cluster_id", msg.ClusterID,
		"sync_type", msg.SyncType,
		"event_type", msg.EventType,
		"resource_type", msg.ResourceType,
		"resource_name", msg.Resource.Name,
		"resource_namespace", msg.Resource.Namespace,
		"resource_data_size", len(data),
	)

	return nil
}

// Close 关闭发布者
func (p *LogPublisher) Close() error {
	slog.Info("日志发布者已关闭")
	return nil
}
