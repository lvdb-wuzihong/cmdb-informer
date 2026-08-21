package informer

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

	corev1 "k8s.io/api/core/v1"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
)

// CRDGVR CRD 资源类型 -> GVR 映射（Watch 与全量同步共用）
// APISIX CRD：apisix.apache.org/v2
var CRDGVR = map[string]schema.GroupVersionResource{
	"apisixroutes":    {Group: "apisix.apache.org", Version: "v2", Resource: "apisixroutes"},
	"apisixupstreams": {Group: "apisix.apache.org", Version: "v2", Resource: "apisixupstreams"},
}

// ResourceInformer 资源 Informer 管理器
type ResourceInformer struct {
	clusterID    string
	clusterType  string
	client       *cluster.ClusterClient
	publisher    publisher.Publisher
	factory      informers.SharedInformerFactory
	dynFactory   dynamicinformer.DynamicSharedInformerFactory // CRD 资源用，按需懒初始化
	resyncPeriod time.Duration
	nsWhitelist  map[string]map[string]struct{} // 资源类型 -> namespace 白名单，未配置表示不过滤
	stopCh       chan struct{}
}

// NewResourceInformer 创建资源 Informer
// nsWhitelist: namespace 白名单（资源类型 -> namespace 集合），非白名单事件直接丢弃不发布
func NewResourceInformer(
	client *cluster.ClusterClient,
	pub publisher.Publisher,
	resyncPeriod time.Duration,
	nsWhitelist map[string]map[string]struct{},
) *ResourceInformer {
	factory := informers.NewSharedInformerFactory(client.Clientset, resyncPeriod)

	return &ResourceInformer{
		clusterID:    client.ClusterID,
		clusterType:  client.ClusterType,
		client:       client,
		publisher:    pub,
		factory:      factory,
		resyncPeriod: resyncPeriod,
		nsWhitelist:  nsWhitelist,
		stopCh:       make(chan struct{}),
	}
}

// RegisterResources 注册要监听的资源
func (r *ResourceInformer) RegisterResources(resources []string) error {
	for _, res := range resources {
		if err := r.registerResource(res); err != nil {
			return fmt.Errorf("注册资源 %s 失败: %w", res, err)
		}
	}
	return nil
}

// registerResource 注册单个资源
func (r *ResourceInformer) registerResource(resource string) error {
	// CRD 资源（如 APISIX）走 dynamic informer，typed informer 不支持
	if _, isCRD := CRDGVR[resource]; isCRD {
		return r.registerCRDResource(resource)
	}

	var informer cache.SharedIndexInformer

	switch resource {
	case "nodes":
		informer = r.factory.Core().V1().Nodes().Informer()
	case "namespaces":
		informer = r.factory.Core().V1().Namespaces().Informer()
	case "pods":
		informer = r.factory.Core().V1().Pods().Informer()
	case "services":
		informer = r.factory.Core().V1().Services().Informer()
	case "endpoints":
		informer = r.factory.Core().V1().Endpoints().Informer()
	case "persistentvolumes":
		informer = r.factory.Core().V1().PersistentVolumes().Informer()
	case "persistentvolumeclaims":
		informer = r.factory.Core().V1().PersistentVolumeClaims().Informer()
	case "configmaps":
		informer = r.factory.Core().V1().ConfigMaps().Informer()
	case "secrets":
		informer = r.factory.Core().V1().Secrets().Informer()
	case "serviceaccounts":
		informer = r.factory.Core().V1().ServiceAccounts().Informer()
	case "deployments":
		informer = r.factory.Apps().V1().Deployments().Informer()
	case "statefulsets":
		informer = r.factory.Apps().V1().StatefulSets().Informer()
	case "daemonsets":
		informer = r.factory.Apps().V1().DaemonSets().Informer()
	case "ingresses":
		informer = r.factory.Networking().V1().Ingresses().Informer()
	default:
		return fmt.Errorf("不支持的资源类型: %s", resource)
	}

	handler := r.buildHandler(resource)
	if _, err := informer.AddEventHandler(handler); err != nil {
		return fmt.Errorf("添加事件处理器失败: %w", err)
	}

	slog.Info("资源已注册监听",
		"cluster_id", r.clusterID,
		"resource", resource,
	)

	return nil
}

// registerCRDResource 注册 CRD 资源监听（dynamic informer）
func (r *ResourceInformer) registerCRDResource(resource string) error {
	if r.dynFactory == nil {
		r.dynFactory = dynamicinformer.NewDynamicSharedInformerFactory(r.client.Dynamic, r.resyncPeriod)
	}

	gvr := CRDGVR[resource]
	informer := r.dynFactory.ForResource(gvr).Informer()

	handler := r.buildHandler(resource)
	if _, err := informer.AddEventHandler(handler); err != nil {
		return fmt.Errorf("添加 CRD 事件处理器失败: %w", err)
	}

	slog.Info("CRD 资源已注册监听",
		"cluster_id", r.clusterID,
		"resource", resource,
		"gvr", gvr.String(),
	)

	return nil
}

// namespaceAllowed 判断对象是否通过 namespace 白名单过滤
// 未配置白名单的资源类型、集群级资源（namespace 为空）均放行
func (r *ResourceInformer) namespaceAllowed(resourceType string, obj interface{}) bool {
	set, ok := r.nsWhitelist[resourceType]
	if !ok {
		return true
	}
	metaObj, ok := obj.(metav1.Object)
	if !ok {
		return true
	}
	ns := metaObj.GetNamespace()
	if ns == "" {
		return true
	}
	_, allowed := set[ns]
	if !allowed {
		slog.Debug("事件不在 namespace 白名单，已丢弃",
			"cluster_id", r.clusterID,
			"resource_type", resourceType,
			"namespace", ns,
			"name", metaObj.GetName(),
		)
	}
	return allowed
}

// buildHandler 构建事件处理器
func (r *ResourceInformer) buildHandler(resourceType string) cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if !r.namespaceAllowed(resourceType, obj) {
				return
			}
			msg := r.buildMessage(message.SyncTypeWatch, message.EventTypeAdd, resourceType, obj, nil)
			if err := r.publisher.Publish(msg); err != nil {
				slog.Error("发布 Add 事件失败",
					"error", err,
					"cluster_id", r.clusterID,
					"resource_type", resourceType,
				)
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if !r.namespaceAllowed(resourceType, newObj) {
				return
			}
			msg := r.buildMessage(message.SyncTypeWatch, message.EventTypeUpdate, resourceType, newObj, oldObj)
			if err := r.publisher.Publish(msg); err != nil {
				slog.Error("发布 Update 事件失败",
					"error", err,
					"cluster_id", r.clusterID,
					"resource_type", resourceType,
				)
			}
		},
		DeleteFunc: func(obj interface{}) {
			// 处理 DeletedFinalStateUnknown（对象在删除时未被观察到）
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if !r.namespaceAllowed(resourceType, obj) {
				return
			}
			msg := r.buildMessage(message.SyncTypeWatch, message.EventTypeDelete, resourceType, obj, nil)
			if err := r.publisher.Publish(msg); err != nil {
				slog.Error("发布 Delete 事件失败",
					"error", err,
					"cluster_id", r.clusterID,
					"resource_type", resourceType,
				)
			}
		},
	}
}

// buildMessage 构建统一消息格式
func (r *ResourceInformer) buildMessage(
	syncType message.SyncType,
	eventType message.EventType,
	resourceType string,
	obj interface{},
	oldObj interface{},
) message.MQMessage {
	resource := r.extractResourceData(obj)
	var oldResource *message.ResourceData
	if oldObj != nil {
		oldResource = r.extractResourceData(oldObj)
	}

	return message.MQMessage{
		MessageID:    uuid.New().String(),
		ClusterID:    r.clusterID,
		ClusterType:  r.clusterType,
		SyncType:     syncType,
		EventType:    eventType,
		ResourceType: resourceType,
		Timestamp:    time.Now(),
		Resource:     resource,
		OldResource:  oldResource,
	}
}

// extractResourceData 从 K8S 对象提取资源数据
func (r *ResourceInformer) extractResourceData(obj interface{}) *message.ResourceData {
	if obj == nil {
		return nil
	}

	runtimeObj, ok := obj.(runtime.Object)
	if !ok {
		slog.Warn("对象不是 runtime.Object", "type", fmt.Sprintf("%T", obj))
		return nil
	}

	// 获取通用元数据
	metaObj, ok := obj.(metav1.Object)
	if !ok {
		return nil
	}

	// 序列化原始对象
	raw, err := json.Marshal(runtimeObj)
	if err != nil {
		slog.Warn("序列化原始对象失败", "error", err)
	}

	data := &message.ResourceData{
		UID:             string(metaObj.GetUID()),
		Name:            metaObj.GetName(),
		Namespace:       metaObj.GetNamespace(),
		Labels:          metaObj.GetLabels(),
		Annotations:     metaObj.GetAnnotations(),
		ResourceVersion: metaObj.GetResourceVersion(),
		Raw:             raw,
	}

	// 提取 Spec 和 Status
	r.extractSpecAndStatus(obj, data)

	return data
}

// extractSpecAndStatus 提取 Spec 和 Status
func (r *ResourceInformer) extractSpecAndStatus(obj interface{}, data *message.ResourceData) {
	switch o := obj.(type) {
	case *corev1.Pod:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *corev1.Service:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *corev1.Node:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *appsv1.Deployment:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *appsv1.StatefulSet:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *appsv1.DaemonSet:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *networkingv1.Ingress:
		if spec, err := json.Marshal(o.Spec); err == nil {
			data.Spec = spec
		}
		if status, err := json.Marshal(o.Status); err == nil {
			data.Status = status
		}
	case *unstructured.Unstructured:
		// CRD 资源（如 ApisixRoute/ApisixUpstream）：从原始 map 提取
		if spec, ok := o.Object["spec"]; ok {
			if b, err := json.Marshal(spec); err == nil {
				data.Spec = b
			}
		}
		if status, ok := o.Object["status"]; ok {
			if b, err := json.Marshal(status); err == nil {
				data.Status = b
			}
		}
	}
}

// Start 启动 Informer
func (r *ResourceInformer) Start(ctx context.Context) {
	slog.Info("启动 Informer", "cluster_id", r.clusterID)
	r.factory.Start(r.stopCh)
	if r.dynFactory != nil {
		r.dynFactory.Start(r.stopCh)
	}
	r.factory.WaitForCacheSync(r.stopCh)
	if r.dynFactory != nil {
		r.dynFactory.WaitForCacheSync(r.stopCh)
	}
	slog.Info("Informer 缓存已同步", "cluster_id", r.clusterID)

	// 等待上下文取消
	<-ctx.Done()
	slog.Info("正在停止 Informer", "cluster_id", r.clusterID)
	close(r.stopCh)
}

// GetFactory 返回 SharedInformerFactory（供全量同步器使用）
func (r *ResourceInformer) GetFactory() informers.SharedInformerFactory {
	return r.factory
}

// GetClientset 返回 Kubernetes 客户端
func (r *ResourceInformer) GetClientset() *cluster.ClusterClient {
	return r.client
}
