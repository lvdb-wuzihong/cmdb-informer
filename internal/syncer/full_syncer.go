package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/cmdb-informer/cmdb-informer/internal/cluster"
	"github.com/cmdb-informer/cmdb-informer/internal/message"
	"github.com/cmdb-informer/cmdb-informer/internal/publisher"
	"github.com/google/uuid"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// FullSyncer 全量同步器
type FullSyncer struct {
	clusterID   string
	clusterType string
	client      *cluster.ClusterClient
	publisher   publisher.Publisher
}

// NewFullSyncer 创建全量同步器
func NewFullSyncer(
	client *cluster.ClusterClient,
	pub publisher.Publisher,
) *FullSyncer {
	return &FullSyncer{
		clusterID:   client.ClusterID,
		clusterType: client.ClusterType,
		client:      client,
		publisher:   pub,
	}
}

// Sync 执行全量同步
func (s *FullSyncer) Sync(ctx context.Context, syncType message.SyncType, resources []string) error {
	slog.Info("开始全量同步",
		"cluster_id", s.clusterID,
		"sync_type", syncType,
		"resources", resources,
	)

	startTime := time.Now()
	totalCount := 0

	for _, resource := range resources {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		count, err := s.syncResource(ctx, syncType, resource)
		if err != nil {
			slog.Error("同步资源失败",
				"error", err,
				"cluster_id", s.clusterID,
				"resource", resource,
				"sync_type", syncType,
			)
			return fmt.Errorf("同步资源 %s 失败: %w", resource, err)
		}
		totalCount += count
	}

	slog.Info("全量同步完成",
		"cluster_id", s.clusterID,
		"sync_type", syncType,
		"total_count", totalCount,
		"duration", time.Since(startTime),
	)

	return nil
}

// syncResource 同步单个资源类型
func (s *FullSyncer) syncResource(ctx context.Context, syncType message.SyncType, resource string) (int, error) {
	slog.Info("同步资源", "cluster_id", s.clusterID, "resource", resource, "sync_type", syncType)

	switch resource {
	case "nodes":
		return s.syncNodes(ctx, syncType)
	case "namespaces":
		return s.syncNamespaces(ctx, syncType)
	case "pods":
		return s.syncPods(ctx, syncType)
	case "services":
		return s.syncServices(ctx, syncType)
	case "deployments":
		return s.syncDeployments(ctx, syncType)
	case "statefulsets":
		return s.syncStatefulSets(ctx, syncType)
	case "daemonsets":
		return s.syncDaemonSets(ctx, syncType)
	case "persistentvolumes":
		return s.syncPersistentVolumes(ctx, syncType)
	case "persistentvolumeclaims":
		return s.syncPersistentVolumeClaims(ctx, syncType)
	case "configmaps":
		return s.syncConfigMaps(ctx, syncType)
	case "secrets":
		return s.syncSecrets(ctx, syncType)
	default:
		return 0, fmt.Errorf("不支持的资源类型: %s", resource)
	}
}

// publishItems 批量发布资源
func (s *FullSyncer) publishItems(syncType message.SyncType, resourceType string, items []interface{}) error {
	for _, item := range items {
		metaObj, ok := item.(metav1.Object)
		if !ok {
			continue
		}

		raw, err := json.Marshal(item)
		if err != nil {
			slog.Warn("序列化资源失败", "error", err, "resource", metaObj.GetName())
			continue
		}

		msg := message.MQMessage{
			MessageID:    uuid.New().String(),
			ClusterID:    s.clusterID,
			ClusterType:  s.clusterType,
			SyncType:     syncType,
			EventType:    message.EventTypeSnapshot,
			ResourceType: resourceType,
			Timestamp:    time.Now(),
			Resource: &message.ResourceData{
				UID:             string(metaObj.GetUID()),
				Name:            metaObj.GetName(),
				Namespace:       metaObj.GetNamespace(),
				Labels:          metaObj.GetLabels(),
				Annotations:     metaObj.GetAnnotations(),
				ResourceVersion: metaObj.GetResourceVersion(),
				Raw:             raw,
			},
		}

		if err := s.publisher.Publish(msg); err != nil {
			slog.Error("发布消息失败",
				"error", err,
				"cluster_id", s.clusterID,
				"resource_type", resourceType,
				"resource_name", metaObj.GetName(),
			)
			return err
		}
	}
	return nil
}

// --- 各资源同步实现 ---

func (s *FullSyncer) syncNodes(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "nodes", items)
}

func (s *FullSyncer) syncNamespaces(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "namespaces", items)
}

func (s *FullSyncer) syncPods(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "pods", items)
}

func (s *FullSyncer) syncServices(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().Services("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "services", items)
}

func (s *FullSyncer) syncDeployments(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.AppsV1().Deployments("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "deployments", items)
}

func (s *FullSyncer) syncStatefulSets(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.AppsV1().StatefulSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "statefulsets", items)
}

func (s *FullSyncer) syncDaemonSets(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.AppsV1().DaemonSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "daemonsets", items)
}

func (s *FullSyncer) syncPersistentVolumes(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "persistentvolumes", items)
}

func (s *FullSyncer) syncPersistentVolumeClaims(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().PersistentVolumeClaims("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "persistentvolumeclaims", items)
}

func (s *FullSyncer) syncConfigMaps(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().ConfigMaps("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "configmaps", items)
}

func (s *FullSyncer) syncSecrets(ctx context.Context, syncType message.SyncType) (int, error) {
	list, err := s.client.Clientset.CoreV1().Secrets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return 0, err
	}
	items := make([]interface{}, len(list.Items))
	for i := range list.Items {
		items[i] = &list.Items[i]
	}
	return len(items), s.publishItems(syncType, "secrets", items)
}
