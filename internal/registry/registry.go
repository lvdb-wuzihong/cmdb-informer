package registry

import (
	"github.com/cmdb-informer/cmdb-informer/internal/config"
)

// Registry 资源注册表
type Registry struct {
	resources []config.ResourceConfig
}

// NewRegistry 创建资源注册表
func NewRegistry(resources []config.ResourceConfig) *Registry {
	return &Registry{
		resources: resources,
	}
}

// EnabledResources 返回所有启用的资源配置
func (r *Registry) EnabledResources() []config.ResourceConfig {
	var result []config.ResourceConfig
	for _, res := range r.resources {
		if res.Enabled {
			result = append(result, res)
		}
	}
	return result
}

// GetResourceConfig 获取指定资源的配置
func (r *Registry) GetResourceConfig(resource string) (config.ResourceConfig, bool) {
	for _, res := range r.resources {
		if res.Resource == resource {
			return res, true
		}
	}
	return config.ResourceConfig{}, false
}
