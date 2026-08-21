package cluster

import (
	"fmt"
	"log/slog"

	"github.com/cmdb-informer/cmdb-informer/internal/config"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Manager 多集群管理器
type Manager struct {
	clients map[string]*ClusterClient
}

// ClusterClient 单个集群的客户端
type ClusterClient struct {
	ClusterID   string
	ClusterType string
	Config      *rest.Config
	Clientset   kubernetes.Interface
	Dynamic     dynamic.Interface // 动态客户端，用于 CRD 资源（如 APISIX）
}

// NewManager 创建多集群管理器
func NewManager() *Manager {
	return &Manager{
		clients: make(map[string]*ClusterClient),
	}
}

// AddCluster 添加集群
func (m *Manager) AddCluster(cfg config.ClusterConfig) error {
	restConfig, err := BuildClientConfig(cfg)
	if err != nil {
		return fmt.Errorf("构建集群 %s 客户端配置失败: %w", cfg.ID, err)
	}

	// 设置合理的 QPS 和 Burst，避免对 API Server 造成过大压力
	restConfig.QPS = 50
	restConfig.Burst = 100

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return fmt.Errorf("创建集群 %s 客户端失败: %w", cfg.ID, err)
	}

	dynamicClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return fmt.Errorf("创建集群 %s 动态客户端失败: %w", cfg.ID, err)
	}

	m.clients[cfg.ID] = &ClusterClient{
		ClusterID:   cfg.ID,
		ClusterType: cfg.Type,
		Config:      restConfig,
		Clientset:   clientset,
		Dynamic:     dynamicClient,
	}

	slog.Info("集群已添加", "cluster_id", cfg.ID, "cluster_type", cfg.Type, "mode", cfg.Mode)
	return nil
}

// GetClient 获取指定集群的客户端
func (m *Manager) GetClient(clusterID string) (*ClusterClient, bool) {
	client, ok := m.clients[clusterID]
	return client, ok
}

// GetAllClients 获取所有集群客户端
func (m *Manager) GetAllClients() map[string]*ClusterClient {
	return m.clients
}

// BuildClientConfig 根据集群配置构建 rest.Config
func BuildClientConfig(cfg config.ClusterConfig) (*rest.Config, error) {
	if cfg.Mode == "in-cluster" {
		slog.Info("使用 in-cluster 模式", "cluster_id", cfg.ID)
		return rest.InClusterConfig()
	}

	slog.Info("使用 out-of-cluster 模式", "cluster_id", cfg.ID, "kubeconfig", cfg.Kubeconfig)
	return clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
}
