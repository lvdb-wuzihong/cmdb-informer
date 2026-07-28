package publisher

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cmdb-informer/cmdb-informer/internal/message"
)

// LogPublisher 日志发布者（开发/调试用）
// 将事件以 JSON Lines 格式输出到文件，同时在 stdout 打印摘要
type LogPublisher struct {
	topicPrefix string
	logFile     string     // 事件日志文件路径，留空则仅输出 stdout
	file        *os.File   // 日志文件句柄
}

// NewLogPublisher 创建日志发布者
// logFile: 事件日志输出文件路径，如 "logs/events.log"，留空则仅输出到 stdout
func NewLogPublisher(topicPrefix, logFile string) (*LogPublisher, error) {
	p := &LogPublisher{
		topicPrefix: topicPrefix,
		logFile:     logFile,
	}

	if logFile != "" {
		// 确保目录存在
		dir := filepath.Dir(logFile)
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("创建日志目录失败: %w", err)
		}

		// 以追加模式打开文件，不存在则创建
		f, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			return nil, fmt.Errorf("打开日志文件失败: %w", err)
		}
		p.file = f
		slog.Info("使用日志发布者", "topic_prefix", topicPrefix, "log_file", logFile)
	} else {
		slog.Info("使用日志发布者（仅 stdout）", "topic_prefix", topicPrefix)
	}

	return p, nil
}

// Publish 发布消息
// 将完整事件 JSON 写入文件（每行一条），同时在 stdout 打印摘要
func (p *LogPublisher) Publish(msg message.MQMessage) error {
	// 按集群分 topic（对齐 BingOps 规范：k8s-events-{cluster_id}）
	topic := p.topicPrefix + "-" + msg.ClusterID

	// 序列化完整消息为 JSON
	data, err := json.Marshal(msg)
	if err != nil {
		slog.Error("序列化消息失败",
			"error", err,
			"cluster_id", msg.ClusterID,
			"resource_type", msg.ResourceType,
		)
		return err
	}

	// 写入文件（JSON Lines 格式：每行一条完整 JSON）
	if p.file != nil {
		if _, err := p.file.Write(append(data, '\n')); err != nil {
			slog.Error("写入日志文件失败",
				"error", err,
				"log_file", p.logFile,
			)
			return err
		}
	}

	// stdout 打印摘要（便于终端观察）
	slog.Info("发布消息",
		"topic", topic,
		"message_id", msg.MessageID,
		"cluster_id", msg.ClusterID,
		"sync_type", msg.SyncType,
		"event_type", msg.EventType,
		"resource_type", msg.ResourceType,
		"resource_name", msg.Resource.Name,
		"resource_namespace", msg.Resource.Namespace,
	)

	return nil
}

// Close 关闭发布者
func (p *LogPublisher) Close() error {
	if p.file != nil {
		slog.Info("日志发布者已关闭", "log_file", p.logFile)
		return p.file.Close()
	}
	slog.Info("日志发布者已关闭")
	return nil
}
