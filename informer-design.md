# CMDB Informer 方案设计

## 一、项目背景

基于后续建设 CMDB 的需求，K8S 资源会经常动态变化（Pod 创建/销毁、Service 变更、Node 扩缩容等），采用事件驱动方式（Informer）方便 CMDB 实时同步 K8S 相关资源，支持 GKE 和 ACK 多集群统一管理。

## 二、需要监听的 K8S 资源

### 核心资源（第一优先级）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| **Node** | 集群节点 | 节点名称、IP、状态、标签、资源容量、所属实例 |
| **Namespace** | 命名空间 | 命名空间名称、标签、状态 |
| **Pod** | 工作负载实例 | 名称、IP、状态、所属 Node、容器镜像、资源限制 |
| **Deployment** | 无状态应用 | 名称、副本数、镜像版本、标签选择器、策略 |
| **StatefulSet** | 有状态应用 | 名称、副本数、存储卷声明模板 |
| **DaemonSet** | 守护进程 | 名称、镜像、调度策略 |
| **Job / CronJob** | 定时/批处理任务 | 调度表达式、并发策略、历史保留 |

### 网络资源（第二优先级）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| **Service** | 服务 | 名称、类型（ClusterIP/NodePort/LB）、端口、选择器 |
| **Ingress** | 入口规则 | 域名、路由规则、TLS 配置、后端服务 |
| **Endpoint / EndpointSlice** | 服务端点 | Pod IP 与 Service 的映射关系 |

### 存储资源（第二优先级）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| **PersistentVolume** | 持久卷 | 容量、存储类、访问模式、状态 |
| **PersistentVolumeClaim** | 持久卷声明 | 绑定 PV、容量需求、所属命名空间 |
| **StorageClass** | 存储类 | 供应者、回收策略、参数 |

### 配置资源（第三优先级）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| **ConfigMap** | 配置字典 | 名称、所属命名空间、数据键（不存值） |
| **Secret** | 密钥 | 名称、类型、所属命名空间（不存值） |
| **ServiceAccount** | 服务账户 | 名称、关联的 RBAC |

### RBAC 资源（第三优先级）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| **ClusterRole** | 集群角色 | 名称、规则 |
| **ClusterRoleBinding** | 集群角色绑定 | 绑定关系 |
| **Role** | 命名空间角色 | 名称、规则 |
| **RoleBinding** | 命名空间角色绑定 | 绑定关系 |

### 自定义资源 CRD（按需扩展）

| 资源类型 | 说明 | CMDB 关注点 |
|----------|------|-------------|
| 云厂商特有 CRD | GKE: BackendConfig 等 / ACK: AliyunLogConfig 等 | 按实际需求扩展 |

## 三、整体架构

```
┌──────────────┐                          ┌──────────────┐
│   GKE 集群    │                          │   ACK 集群    │
│  API Server   │                          │  API Server   │
└──────┬───────┘                          └──────┬───────┘
       │                                         │
       │  kubeconfig (gcloud)                     │  kubeconfig (阿里云)
       │                                         │
       ▼                                         ▼
┌──────────────────────────────────────────────────────────────┐
│                   CMDB Informer 服务 (Go)                     │
│                                                              │
│  ┌─────────────────┐    ┌──────────────────────────────┐    │
│  │  Full Syncer     │    │  Watch Informer (实时增量)    │    │
│  │  ├ 启动全量获取   │    │  ├ OnAdd                     │    │
│  │  └ 定期全量校验   │    │  ├ OnUpdate                  │    │
│  └────────┬────────┘    │  └ OnDelete                  │    │
│           │              └──────────────┬───────────────┘    │
│           │                             │                    │
│           ▼                             ▼                    │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              统一消息格式转换 (Transformer)             │   │
│  └──────────────────────┬───────────────────────────────┘   │
└─────────────────────────┼────────────────────────────────────┘
                          │
                          ▼
              ┌──────────────────────┐
              │   消息队列 (MQ)       │
              │  Kafka / RocketMQ    │
              │  Topic: cmdb.k8s.*   │
              └──────────┬───────────┘
                         │ 消费
                         ▼
              ┌──────────────────────┐
              │   CMDB 消费者服务      │
              │  ├ 增量事件处理       │
              │  ├ 全量数据校验       │
              │  ├ 资源入库/更新/标记删除 │
              │  └ 数据一致性保障     │
              └──────────┬───────────┘
                         │
                         ▼
              ┌──────────────────────┐
              │   CMDB 数据库         │
              └──────────────────────┘
```

### 三种同步模式

| 模式 | 触发时机 | 行为 | 消息类型 |
|------|----------|------|----------|
| **启动全量** | Informer 服务启动时 | 对所有启用监听的资源执行一次 List，将全量数据发送到 MQ | `full_sync` |
| **定期全量校验** | 按配置周期定时触发 | 再次 List 所有资源，发送全量快照到 MQ，CMDB 消费端与本地数据做 diff 校验，修复不一致 | `periodic_sync` |
| **实时增量** | 持续运行 | 通过 Watch 机制实时接收 Add/Update/Delete 事件，逐条发送到 MQ | `watch_event` |

## 四、核心模块设计

### 4.1 多集群管理（Cluster Manager）

```go
// 统一的多集群管理，每个集群一个 Informer 实例
type ClusterManager struct {
    clusters map[string]*ClusterInformer  // key: clusterID
}

type ClusterInformer struct {
    ClusterID   string
    ClusterType string  // "gke" | "ack"
    Client      kubernetes.Interface
    Factory     informers.SharedInformerFactory
    StopCh      chan struct{}
}
```

- 通过配置文件加载各集群的 kubeconfig
- 支持动态添加/移除集群
- 每个集群独立运行 Informer，通过 `clusterID` 标识数据来源

### 4.2 资源注册表（Resource Registry）

```go
// 可插拔的资源监听配置
type ResourceConfig struct {
    Resource    string       // 资源类型: "pods", "services" ...
    Priority    int          // 优先级: 1(高) 2(中) 3(低)
    Enabled     bool         // 是否启用
    Namespaces  []string     // 限定命名空间（空=全部）
}

// 按需注册要监听的资源，方便后续扩展
registry := NewResourceRegistry()
registry.Register(ResourceConfig{Resource: "pods", Priority: 1, Enabled: true})
registry.Register(ResourceConfig{Resource: "services", Priority: 2, Enabled: true})
```

### 4.3 全量同步器（Full Syncer）

```go
type FullSyncer struct {
    clusterID   string
    client      kubernetes.Interface
    registry    *ResourceRegistry
    publisher   MessagePublisher   // MQ 生产者
    interval    time.Duration      // 定期全量校验间隔
}

// 启动时全量获取：List 所有启用资源，发送到 MQ
func (s *FullSyncer) InitialFullSync() error {
    for _, res := range s.registry.EnabledResources() {
        items, err := s.client.List(res.Resource)
        s.publisher.Publish(Message{
            Source:       s.clusterID,
            SyncType:     "full_sync",
            ResourceType: res.Resource,
            Data:         items,
        })
    }
}

// 定期全量校验：按周期触发，CMDB 消费端做 diff
func (s *FullSyncer) StartPeriodicSync() {
    ticker := time.NewTicker(s.interval)
    for range ticker.C {
        s.InitialFullSync()  // sync_type = "periodic_sync"
    }
}
```

### 4.4 实时 Watch Informer

```go
// Informer 事件回调 → 转换为统一消息 → 发送到 MQ
type WatchHandler struct {
    clusterID string
    publisher MessagePublisher
}

func (h *WatchHandler) OnAdd(obj interface{}) {
    h.publisher.Publish(h.buildMessage("add", obj, nil))
}

func (h *WatchHandler) OnUpdate(oldObj, newObj interface{}) {
    h.publisher.Publish(h.buildMessage("update", newObj, oldObj))
}

func (h *WatchHandler) OnDelete(obj interface{}) {
    h.publisher.Publish(h.buildMessage("delete", obj, nil))
}
```

### 4.5 统一消息格式（MQ Message）

```go
// 发送到消息队列的统一消息格式
type MQMessage struct {
    MessageID     string            `json:"message_id"`      // 消息唯一 ID
    ClusterID     string            `json:"cluster_id"`      // 来源集群
    ClusterType   string            `json:"cluster_type"`    // gke / ack
    SyncType      string            `json:"sync_type"`       // full_sync / periodic_sync / watch_event
    EventType     string            `json:"event_type"`      // add / update / delete / snapshot
    ResourceType  string            `json:"resource_type"`   // pod / service / deployment ...
    Timestamp     time.Time         `json:"timestamp"`
    Resource      *ResourceData     `json:"resource"`        // 当前资源数据
    OldResource   *ResourceData     `json:"old_resource"`    // 变更前数据（仅 update 时）
}

type ResourceData struct {
    UID             string            `json:"uid"`
    Name            string            `json:"name"`
    Namespace       string            `json:"namespace"`
    Labels          map[string]string `json:"labels"`
    Annotations     map[string]string `json:"annotations"`
    ResourceVersion string            `json:"resource_version"`
    Status          json.RawMessage   `json:"status"`
    Spec            json.RawMessage   `json:"spec"`
    Raw             json.RawMessage   `json:"raw"`   // 完整原始对象 JSON
}
```

**MQ Topic 设计示例（Kafka）：**

```
cmdb.k8s.resource.{resource_type}
  例如: cmdb.k8s.resource.pods
        cmdb.k8s.resource.services
        cmdb.k8s.resource.deployments
        cmdb.k8s.resource.nodes

或按集群拆分:
cmdb.k8s.{cluster_id}.{resource_type}
```

### 4.6 CMDB 消费者端逻辑

```go
// CMDB 消费者：从 MQ 消费消息并处理
type CMDBConsumer struct {
    store CMDBStore
}

func (c *CMDBConsumer) Consume(msg MQMessage) {
    switch msg.SyncType {
    case "full_sync":
        // 启动全量：批量 upsert，建立基线数据
        c.handleFullSync(msg)

    case "periodic_sync":
        // 定期校验：与本地数据 diff，修复不一致
        // - MQ 中有但 CMDB 没有 → 补录
        // - CMDB 中有但 MQ 中没有 → 标记删除（可能已丢失 Watch 事件）
        c.handlePeriodicReconciliation(msg)

    case "watch_event":
        // 实时增量：按事件类型处理
        switch msg.EventType {
        case "add":    c.handleAdd(msg)
        case "update": c.handleUpdate(msg)
        case "delete": c.handleDelete(msg)
        }
    }
}
```

**消费者核心职责：**

| 消息类型 | 消费逻辑 |
|----------|----------|
| `full_sync` | 批量 upsert 所有资源，作为 CMDB 基线数据 |
| `periodic_sync` | 与 CMDB 现有数据做全量 diff，补录缺失、标记已不存在的资源 |
| `watch_event.add` | 新增资源入库 |
| `watch_event.update` | 更新资源字段 |
| `watch_event.delete` | 标记资源为已删除（软删除） |

## 五、完整数据流

```
                    Informer 服务启动
                         │
          ┌──────────────┼──────────────┐
          ▼              ▼              ▼
    ① 启动全量 List   ② 启动 Watch    ③ 启动定期全量
    (每个资源一次)    (实时增量)      (Timer 周期触发)
          │              │              │
          ▼              ▼              ▼
    ┌─────────────────────────────────────┐
    │         Transformer (格式转换)       │
    │  K8S 对象 → 统一 MQMessage 格式      │
    │  附加 cluster_id / sync_type /      │
    │  event_type / timestamp             │
    └──────────────────┬──────────────────┘
                       │
                       ▼
              ┌────────────────┐
              │   消息队列 MQ   │
              │  (Kafka 等)    │
              └────────┬───────┘
                       │
                       ▼
              ┌─────────────────────────────────┐
              │        CMDB 消费者服务            │
              │                                 │
              │  full_sync ──▶ 批量 upsert 基线  │
              │  periodic_sync ──▶ diff 校验修复 │
              │  watch_event ──▶ 增量 add/update/delete │
              └────────────────┬────────────────┘
                               │
                               ▼
                      ┌────────────────┐
                      │  CMDB 数据库    │
                      └────────────────┘
```

### 三种同步模式协作关系

```
时间轴 ──────────────────────────────────────────────▶

│◀── 启动 ──▶│◀──────── 稳态运行 ──────────────────────▶│
│             │                                         │
│ full_sync   │ watch_event (持续)     periodic_sync    │
│ (一次性)    │ add/add/update/delete  (每 N 小时)      │
│             │ watch_event ...        periodic_sync    │
│             │ watch_event ...        periodic_sync    │
│             │                        ...              │

作用：         作用：                     作用：
建立基线数据   实时保持 CMDB 同步          兜底校验，修复
                                        Watch 可能遗漏的事件
```

## 六、无状态设计说明

本系统整体采用无状态架构，各业务组件不依赖本地持久化数据，任何节点崩溃后可自动恢复。

### 6.1 各组件状态性分析

| 组件 | 状态性 | 说明 |
|------|--------|------|
| **Informer 服务** | 无状态（可重建） | 不在本地磁盘持久化数据；内存缓存为 client-go 固有机制，重启后通过 `full_sync` 全量 List 重建 |
| **CMDB 消费者服务** | 无状态 | 不在内存中维护资源状态，每次操作基于数据库实时查询做 diff 和处理 |
| **MQ（Kafka）** | 有状态（基础设施） | 消息持久化由 Kafka 自身保障，非业务层状态 |
| **CMDB 数据库** | 有状态 | 数据的唯一真实来源（Source of Truth） |

### 6.2 Informer 内存缓存处理

client-go 的 Informer 必然在内存中维护一份资源缓存（Store/Indexer），这是 K8S Watch 机制的固有设计，无法避免：

```
Watch 事件 → Informer 内存 Store (Indexer) → 触发 OnAdd/OnUpdate/OnDelete 回调
                      ↑
               内存缓存（可丢弃、可重建）
```

**为什么不影响无状态设计：**

| 场景 | 行为 | 数据安全性 |
|------|------|------------|
| 正常运行 | 内存缓存 + Watch 增量 → 发送到 MQ | MQ 持久化，数据不丢失 |
| Informer 重启 | 内存缓存丢失 → 触发 `full_sync` 全量 List → 重新发送到 MQ | CMDB 通过 `full_sync` 消息自动修复，无数据丢失 |
| Watch 断线重连 | 从 `resourceVersion` 继续 Watch，若版本过期则自动重新 List | client-go 内部自动处理，对上层透明 |

### 6.3 无状态保障原则

1. **Informer 服务不在本地磁盘持久化任何数据**
   - 不写本地缓存文件、不保存 `resourceVersion` 到磁盘
   - 重启后直接执行 `full_sync`，从 API Server 获取最新全量数据

2. **CMDB 消费者不在内存中维护资源状态**
   - `periodic_sync` 的 diff 校验每次实时查询 CMDB 数据库，不依赖消费者内存
   - `watch_event` 的处理为幂等操作（upsert），可安全重试

3. **数据唯一真实来源为 CMDB 数据库**
   - Informer 服务不持有“权威”数据，K8S API Server 才是上游真实来源
   - CMDB 数据库是下游消费端的唯一数据依赖
   - MQ 仅作为传输通道，消息过期后由 Kafka 自身清理

4. **任何组件崩溃可自动恢复，无需人工干预**
   - Informer 崩溃重启 → `full_sync` 重建基线 → Watch 继续增量
   - 消费者崩溃重启 → 从 MQ 消费位点继续消费（Kafka offset 保障）
   - MQ 不可用 → Informer 侧发送失败重试，恢复后自动追补

### 6.4 崩溃恢复流程

```
Informer 服务崩溃重启：
  ① 进程重启
  ② 加载 kubeconfig，连接各集群 API Server
  ③ 执行 full_sync，全量 List 所有资源发送到 MQ（sync_type = full_sync）
  ④ 启动 Watch Informer，进入实时增量模式
  ⑤ 启动 periodic_sync 定时器
  → 全程无需人工干预，CMDB 通过 full_sync 消息自动校准

CMDB 消费者崩溃重启：
  ① 进程重启
  ② 从 Kafka 消费位点（offset）继续消费
  ③ 处理积压消息（幂等操作，重复消费不影响结果）
  → 全程无需人工干预

Kafka 不可用期间：
  ① Informer 侧发送失败，进入重试队列
  ② Kafka 恢复后，重试队列自动追补发送
  ③ 若间隔过长，下一次 periodic_sync 会兜底修复
```

## 七、部署策略

Informer 服务支持两种部署模式，可根据实际场景选择或混合使用。

### 7.1 两种部署模式对比

| 维度 | 集群内部署（In-Cluster） | 集群外部署（Out-of-Cluster） |
|------|--------------------------|--------------------------------|
| **kubeconfig** | 不需要，使用 ServiceAccount 自动发现 | 需要，每个集群一份 kubeconfig |
| **连接范围** | 只能连接当前所在集群 | 可连接任意多个集群 |
| **多集群支持** | 每个集群各部署一个 Informer 实例 | 一个 Informer 实例可管理多个集群 |
| **资源占用** | 每个集群占用 1 个 Pod | 集中在一个地方运行 |
| **网络延迟** | 到 API Server 延迟极低（集群内网） | 取决于外部网络到集群的距离 |
| **运维复杂度** | 多集群需维护多份部署 | 单点运维，但需管理多份 kubeconfig |

### 7.2 架构示意

**方案 A：集群内部署（每个集群各跑一个 Informer）**

```
┌─────────────────────┐          ┌─────────────────────┐
│      GKE 集群         │          │      ACK 集群         │
│  ┌─────────────────┐│          │  ┌─────────────────┐│
│  │ Informer Pod     ││          │  │ Informer Pod     ││
│  │ (ServiceAccount) ││          │  │ (ServiceAccount) ││
│  │ InClusterConfig  ││          │  │ InClusterConfig  ││
│  └────────┬─────────┘│          │  └────────┬─────────┘│
└─────────────┼───────────┘          └─────────────┼───────────┘
              │                                  │
              ▼                                  ▼
         ┌────────────────────────────────────────────┐
         │               MQ (Kafka)                    │
         │  topic: cmdb.k8s.gke-prod.*                │
         │  topic: cmdb.k8s.ack-prod.*                │
         └────────────────────────┬───────────────────┘
                                  │
                                  ▼
                         CMDB 消费者服务
```

**方案 B：集群外部署（一个 Informer 管理多集群）**

```
┌──────────────┐          ┌──────────────┐
│   GKE 集群    │          │   ACK 集群    │
│  API Server  │          │  API Server  │
└───────┬───────┘          └───────┬───────┘
        │ kubeconfig (gcloud)      │ kubeconfig (阿里云)
        └────────────┬────────────┘
                     ▼
            ┌────────────────┐
            │ Informer 服务   │  ← 集中部署，加载多份 kubeconfig
            │ (多集群管理)    │
            └───────┬────────┘
                    ▼
               MQ (Kafka)
                    │
                    ▼
            CMDB 消费者服务
```

### 7.3 选型建议

| 场景 | 推荐方案 |
|------|----------|
| 集群数量少（2–3 个） | 方案 A：集群内部署，简单可靠，无需管理 kubeconfig |
| 集群数量多（>5 个） | 方案 B：集群外部署，集中管理更高效 |
| 需要统一运维、统一监控 | 方案 B |
| 安全隔离要求高（不同环境/租户） | 方案 A |
| GKE + ACK 混合，且集群总数少 | 方案 A：GKE 和 ACK 各自集群内部署 |

### 7.4 代码层统一抽象

两种模式通过配置区分，代码层面统一抽象：

```go
// 配置结构
type ClusterConfig struct {
    ID         string `yaml:"id"`
    Type       string `yaml:"type"`        // gke / ack
    Mode       string `yaml:"mode"`        // in-cluster / out-of-cluster
    Kubeconfig string `yaml:"kubeconfig"` // out-of-cluster 时必填
}

// 统一构建客户端配置
func BuildClientConfig(cluster ClusterConfig) (*rest.Config, error) {
    if cluster.Mode == "in-cluster" {
        return rest.InClusterConfig()
    }
    return clientcmd.BuildConfigFromFlags("", cluster.Kubeconfig)
}
```

### 7.5 RBAC 权限配置（集群内部署）

集群内部署时需配置 ServiceAccount，权限遵循最小化原则（只读）：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: cmdb-informer
  namespace: cmdb-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: cmdb-informer-readonly
rules:
  # 核心资源（只读）
  - apiGroups: [""]
    resources: ["nodes", "namespaces", "pods", "services",
                "endpoints", "persistentvolumes",
                "persistentvolumeclaims", "configmaps",
                "secrets", "serviceaccounts"]
    verbs: ["get", "list", "watch"]
  # 工作负载资源（只读）
  - apiGroups: ["apps"]
    resources: ["deployments", "statefulsets", "daemonsets"]
    verbs: ["get", "list", "watch"]
  # 批处理资源（只读）
  - apiGroups: ["batch"]
    resources: ["jobs", "cronjobs"]
    verbs: ["get", "list", "watch"]
  # 网络资源（只读）
  - apiGroups: ["networking.k8s.io"]
    resources: ["ingresses"]
    verbs: ["get", "list", "watch"]
  # 存储资源（只读）
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses"]
    verbs: ["get", "list", "watch"]
  # RBAC 资源（只读）
  - apiGroups: ["rbac.authorization.k8s.io"]
    resources: ["clusterroles", "clusterrolebindings",
                "roles", "rolebindings"]
    verbs: ["get", "list", "watch"]
  # 服务发现（EndpointSlice）
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["get", "list", "watch"]
  # APISIX CRD（启用 apisixroutes/apisixupstreams 采集时需要）
  - apiGroups: ["apisix.apache.org"]
    resources: ["apisixroutes", "apisixupstreams"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: cmdb-informer-binding
subjects:
  - kind: ServiceAccount
    name: cmdb-informer
    namespace: cmdb-system
roleRef:
  kind: ClusterRole
  name: cmdb-informer-readonly
  apiGroup: rbac.authorization.k8s.io
```

## 八、关键配置项

```yaml
# config.yaml
clusters:
  - id: gke-prod
    type: gke
    mode: in-cluster            # in-cluster / out-of-cluster
    enabled: true
  - id: ack-prod
    type: ack
    mode: out-of-cluster
    kubeconfig: /path/to/ack-kubeconfig
    enabled: true

resources:
  - resource: nodes
    priority: 1
    enabled: true
  - resource: pods
    priority: 1
    enabled: true
  - resource: deployments
    priority: 1
    enabled: true
  - resource: services
    priority: 2
    enabled: true
  - resource: ingresses
    priority: 2
    enabled: true
  - resource: persistentvolumes
    priority: 2
    enabled: true
  - resource: configmaps
    priority: 3
    enabled: false    # 按需开启
  - resource: secrets
    priority: 3
    enabled: false    # 安全考虑默认关闭

sync:
  # 启动全量
  initial_full_sync:
    enabled: true
  # 定期全量校验
  periodic_sync:
    enabled: true
    interval: "6h"              # 每 6 小时全量校验一次
  # 实时 Watch
  watch:
    resync_period: "0"          # Informer 内部 resync（0=禁用，依赖定期全量兜底）

message_queue:
  type: kafka                   # kafka / rocketmq / rabbitmq
  brokers:
    - kafka-01:9092
    - kafka-02:9092
  topic_prefix: "cmdb.k8s"     # 最终 topic: cmdb.k8s.resource.pods
  producer:
    batch_size: 100
    flush_interval: "1s"

consumer:
  group_id: "cmdb-consumer-group"
  worker_count: 5              # 消费并发数
  auto_offset_reset: "latest"
```

## 九、实施路线

### Phase 1：基础框架（1-2 周）
- [ ] 项目骨架搭建（Go Module 初始化）
- [ ] 多集群 kubeconfig 管理
- [ ] 核心资源 Informer（Node、Pod、Deployment、Service）
- [ ] 实时 Watch 事件回调（Add/Update/Delete）
- [ ] 启动全量 List 获取

### Phase 2：消息队列对接（1-2 周）
- [ ] 统一消息格式定义（MQMessage）
- [ ] MQ 生产者实现（Kafka Producer）
- [ ] Watch 事件 → 统一格式 → 发送到 MQ
- [ ] 启动全量 → 统一格式 → 发送到 MQ

### Phase 3：CMDB 消费者（1-2 周）
- [ ] MQ 消费者服务搭建
- [ ] full_sync 消息处理（批量 upsert 基线数据）
- [ ] watch_event 消息处理（增量 add/update/delete）
- [ ] CMDB 数据模型 & 表结构设计

### Phase 4：定期校验 & 扩展（1-2 周）
- [ ] 定期全量同步器（Periodic Syncer）
- [ ] 消费者端 diff 校验逻辑（补录 + 标记删除）
- [ ] 扩展到更多资源类型（StatefulSet、DaemonSet、Ingress 等）
- [ ] 健康检查 & 监控指标暴露

### Phase 5：生产就绪（1-2 周）
- [ ] RBAC 权限最小化配置
- [ ] 异常恢复 & 断线重连测试
- [ ] MQ 消费积压 & 告警
- [ ] 性能压测（大集群模拟）
- [ ] 部署方案（Helm Chart）

## 十、技术栈

| 组件 | 技术选型 |
|------|----------|
| 语言 | Go |
| K8S SDK | client-go |
| 配置管理 | Viper / YAML |
| 日志 | Zap / Slog |
| 监控 | Prometheus metrics |
| 消息队列 | Kafka / RocketMQ |
| CMDB 数据库 | MySQL / PostgreSQL（按 CMDB 选型） |
| 部署 | Docker + Helm Chart |
