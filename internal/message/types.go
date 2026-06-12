package message

import (
	"encoding/json"
	"time"
)

// SyncType 同步类型
type SyncType string

const (
	SyncTypeFull      SyncType = "full_sync"      // 启动全量同步
	SyncTypePeriodic  SyncType = "periodic_sync"  // 定期全量校验
	SyncTypeWatch     SyncType = "watch_event"    // 实时 Watch 增量
)

// EventType 事件类型
type EventType string

const (
	EventTypeAdd      EventType = "add"
	EventTypeUpdate   EventType = "update"
	EventTypeDelete   EventType = "delete"
	EventTypeSnapshot EventType = "snapshot" // 全量快照中的单条记录
)

// MQMessage 发送到消息队列的统一消息格式
type MQMessage struct {
	MessageID    string        `json:"message_id"`
	ClusterID    string        `json:"cluster_id"`
	ClusterType  string        `json:"cluster_type"`
	SyncType     SyncType      `json:"sync_type"`
	EventType    EventType     `json:"event_type"`
	ResourceType string        `json:"resource_type"`
	Timestamp    time.Time     `json:"timestamp"`
	Resource     *ResourceData `json:"resource"`
	OldResource  *ResourceData `json:"old_resource,omitempty"` // 仅 update 时有值
}

// ResourceData 资源数据
type ResourceData struct {
	UID             string            `json:"uid"`
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty"`
	ResourceVersion string            `json:"resource_version"`
	Status          json.RawMessage   `json:"status,omitempty"`
	Spec            json.RawMessage   `json:"spec,omitempty"`
	Raw             json.RawMessage   `json:"raw,omitempty"` // 完整原始对象 JSON
}
