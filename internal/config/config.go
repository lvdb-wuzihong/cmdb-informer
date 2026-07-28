package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config 应用配置
type Config struct {
	Clusters     []ClusterConfig    `yaml:"clusters"`
	Resources    []ResourceConfig   `yaml:"resources"`
	Sync         SyncConfig         `yaml:"sync"`
	MessageQueue MessageQueueConfig `yaml:"message_queue"`
	Consumer     ConsumerConfig     `yaml:"consumer"`
}

// ClusterConfig 集群配置
type ClusterConfig struct {
	ID         string `yaml:"id"`
	Type       string `yaml:"type"`        // gke / ack
	Mode       string `yaml:"mode"`        // in-cluster / out-of-cluster
	Kubeconfig string `yaml:"kubeconfig"`  // out-of-cluster 时必填
	Enabled    bool   `yaml:"enabled"`
}

// ResourceConfig 资源配置
type ResourceConfig struct {
	Resource   string   `yaml:"resource"`
	Priority   int      `yaml:"priority"`
	Enabled    bool     `yaml:"enabled"`
	Namespaces []string `yaml:"namespaces,omitempty"`
}

// SyncConfig 同步配置
type SyncConfig struct {
	InitialFullSync InitialFullSyncConfig `yaml:"initial_full_sync"`
	PeriodicSync    PeriodicSyncConfig    `yaml:"periodic_sync"`
	Watch           WatchConfig           `yaml:"watch"`
}

// InitialFullSyncConfig 启动全量同步配置
type InitialFullSyncConfig struct {
	Enabled bool `yaml:"enabled"`
}

// PeriodicSyncConfig 定期全量校验配置
type PeriodicSyncConfig struct {
	Enabled  bool   `yaml:"enabled"`
	Interval string `yaml:"interval"` // e.g. "6h"
}

// WatchConfig Watch 配置
type WatchConfig struct {
	ResyncPeriod string `yaml:"resync_period"` // e.g. "0" 表示禁用
}

// MessageQueueConfig 消息队列配置
type MessageQueueConfig struct {
	Type        string         `yaml:"type"` // kafka / rocketmq / rabbitmq / log (开发用)
	Brokers     []string       `yaml:"brokers"`
	TopicPrefix string         `yaml:"topic_prefix"`
	LogFile     string         `yaml:"log_file"` // type=log 时事件日志输出文件路径，留空则仅输出到 stdout
	Producer    ProducerConfig `yaml:"producer"`
}

// ProducerConfig 生产者配置
type ProducerConfig struct {
	BatchSize     int    `yaml:"batch_size"`
	FlushInterval string `yaml:"flush_interval"`
}

// ConsumerConfig 消费者配置
type ConsumerConfig struct {
	GroupID         string `yaml:"group_id"`
	WorkerCount     int    `yaml:"worker_count"`
	AutoOffsetReset string `yaml:"auto_offset_reset"`
}

// Load 从文件加载配置
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("配置校验失败: %w", err)
	}

	return &cfg, nil
}

// Validate 配置校验
func (c *Config) Validate() error {
	if len(c.Clusters) == 0 {
		return fmt.Errorf("至少需要配置一个集群")
	}

	enabledCount := 0
	for _, cluster := range c.Clusters {
		if !cluster.Enabled {
			continue
		}
		enabledCount++
		if cluster.ID == "" {
			return fmt.Errorf("集群 ID 不能为空")
		}
		if cluster.Mode == "out-of-cluster" && cluster.Kubeconfig == "" {
			return fmt.Errorf("集群 %s 为 out-of-cluster 模式，必须配置 kubeconfig", cluster.ID)
		}
	}
	if enabledCount == 0 {
		return fmt.Errorf("至少需要启用一个集群")
	}

	if len(c.Resources) == 0 {
		return fmt.Errorf("至少需要配置一种监听资源")
	}

	return nil
}

// EnabledClusters 返回所有启用的集群配置
func (c *Config) EnabledClusters() []ClusterConfig {
	var result []ClusterConfig
	for _, cluster := range c.Clusters {
		if cluster.Enabled {
			result = append(result, cluster)
		}
	}
	return result
}

// EnabledResources 返回所有启用的资源配置
func (c *Config) EnabledResources() []ResourceConfig {
	var result []ResourceConfig
	for _, res := range c.Resources {
		if res.Enabled {
			result = append(result, res)
		}
	}
	return result
}

// NamespaceWhitelist 构建资源类型 -> namespace 白名单集合
// 资源未配置 namespaces（或为空）时不在返回结果中，表示不过滤
func NamespaceWhitelist(resources []ResourceConfig) map[string]map[string]struct{} {
	whitelist := make(map[string]map[string]struct{})
	for _, res := range resources {
		if len(res.Namespaces) == 0 {
			continue
		}
		set := make(map[string]struct{}, len(res.Namespaces))
		for _, ns := range res.Namespaces {
			set[ns] = struct{}{}
		}
		whitelist[res.Resource] = set
	}
	return whitelist
}
