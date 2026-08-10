package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/cmdb-informer/cmdb-informer/internal/cluster"
	"github.com/cmdb-informer/cmdb-informer/internal/config"
	"github.com/cmdb-informer/cmdb-informer/internal/informer"
	"github.com/cmdb-informer/cmdb-informer/internal/message"
	"github.com/cmdb-informer/cmdb-informer/internal/publisher"
	"github.com/cmdb-informer/cmdb-informer/internal/syncer"
)

var (
	configPath = flag.String("config", "config.yaml", "配置文件路径")
)

func main() {
	flag.Parse()

	// 初始化结构化日志
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	slog.Info("CMDB Informer 启动", "config", *configPath)

	// 加载配置
	cfg, err := config.Load(*configPath)
	if err != nil {
		slog.Error("加载配置失败", "error", err)
		os.Exit(1)
	}

	slog.Info("配置加载成功",
		"clusters_count", len(cfg.EnabledClusters()),
		"resources_count", len(cfg.EnabledResources()),
		"mq_type", cfg.MessageQueue.Type,
	)

	// 创建上下文，支持优雅退出
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 监听系统信号
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// 创建消息发布者
	pub, err := createPublisher(cfg)
	if err != nil {
		slog.Error("创建消息发布者失败", "error", err)
		os.Exit(1)
	}
	defer pub.Close()

	// 创建多集群管理器
	clusterMgr := cluster.NewManager()
	for _, clusterCfg := range cfg.EnabledClusters() {
		if err := clusterMgr.AddCluster(clusterCfg); err != nil {
			slog.Error("添加集群失败",
				"error", err,
				"cluster_id", clusterCfg.ID,
			)
			os.Exit(1)
		}
	}

	// 获取启用的资源列表与 namespace 白名单
	enabledResourceCfgs := cfg.EnabledResources()
	var enabledResources []string
	for _, res := range enabledResourceCfgs {
		enabledResources = append(enabledResources, res.Resource)
	}
	nsWhitelist := config.NamespaceWhitelist(enabledResourceCfgs)

	// 解析 resync period
	resyncPeriod := parseResyncPeriod(cfg.Sync.Watch.ResyncPeriod)

	// 为每个集群启动 Informer 和全量同步
	var wg sync.WaitGroup

	for _, client := range clusterMgr.GetAllClients() {
		// 创建资源 Informer
		resInformer := informer.NewResourceInformer(client, pub, resyncPeriod, nsWhitelist)
		if err := resInformer.RegisterResources(enabledResources); err != nil {
			slog.Error("注册资源监听失败",
				"error", err,
				"cluster_id", client.ClusterID,
			)
			os.Exit(1)
		}

		// 启动 Watch Informer（在后台运行）
		wg.Add(1)
		go func() {
			defer wg.Done()
			resInformer.Start(ctx)
		}()

		// 启动全量同步（如果启用）
		if cfg.Sync.InitialFullSync.Enabled {
			wg.Add(1)
			go func(c *cluster.ClusterClient) {
				defer wg.Done()
				fullSyncer := syncer.NewFullSyncer(c, pub, nsWhitelist)
				// 等待 Informer 缓存同步完成后再执行全量同步
				time.Sleep(2 * time.Second) // 简单等待缓存同步
				if err := fullSyncer.Sync(ctx, message.SyncTypeFull, enabledResources); err != nil {
					slog.Error("启动全量同步失败",
						"error", err,
						"cluster_id", c.ClusterID,
					)
				}
			}(client)
		}

		// 启动定期全量校验（如果启用）
		if cfg.Sync.PeriodicSync.Enabled {
			interval, err := time.ParseDuration(cfg.Sync.PeriodicSync.Interval)
			if err != nil {
				slog.Error("解析定期同步间隔失败",
					"error", err,
					"interval", cfg.Sync.PeriodicSync.Interval,
				)
				os.Exit(1)
			}

			wg.Add(1)
			go func(c *cluster.ClusterClient) {
				defer wg.Done()
				fullSyncer := syncer.NewFullSyncer(c, pub, nsWhitelist)
				periodicSyncer := syncer.NewPeriodicSyncer(fullSyncer, interval, enabledResources)
				periodicSyncer.Start(ctx)
			}(client)
		}
	}

	slog.Info("CMDB Informer 已启动，等待退出信号...")

	// 等待退出信号
	sig := <-sigCh
	slog.Info("收到退出信号", "signal", sig)

	// 优雅退出
	cancel()
	slog.Info("正在优雅退出...")

	// 等待所有协程完成
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("所有组件已停止")
	case <-time.After(30 * time.Second):
		slog.Warn("优雅退出超时，强制退出")
	}

	slog.Info("CMDB Informer 已退出")
}

// createPublisher 根据配置创建消息发布者
func createPublisher(cfg *config.Config) (publisher.Publisher, error) {
	topicPrefix := cfg.MessageQueue.TopicPrefix
	if topicPrefix == "" {
		// 默认对齐 BingOps Topic 规范：k8s-events-{cluster_id}
		topicPrefix = "k8s-events"
	}

	logFile := cfg.MessageQueue.LogFile

	switch cfg.MessageQueue.Type {
	case "kafka":
		flushInterval, err := time.ParseDuration(cfg.MessageQueue.Producer.FlushInterval)
		if err != nil {
			slog.Warn("解析 flush_interval 失败，使用默认值 1s",
				"error", err,
				"value", cfg.MessageQueue.Producer.FlushInterval,
			)
			flushInterval = time.Second
		}
		return publisher.NewKafkaPublisher(
			cfg.MessageQueue.Brokers,
			topicPrefix,
			cfg.MessageQueue.Producer.BatchSize,
			flushInterval,
		)
	case "rocketmq":
		// TODO: Phase 2 实现 RocketMQ 生产者
		slog.Warn("RocketMQ 生产者尚未实现，使用日志发布者替代")
		return publisher.NewLogPublisher(topicPrefix, logFile)
	default:
		// 默认使用日志发布者（开发模式）
		return publisher.NewLogPublisher(topicPrefix, logFile)
	}
}

// parseResyncPeriod 解析 resync period 配置
func parseResyncPeriod(period string) time.Duration {
	if period == "" || period == "0" {
		return 0
	}
	d, err := time.ParseDuration(period)
	if err != nil {
		slog.Warn("解析 resync_period 失败，使用默认值 0",
			"error", err,
			"value", period,
		)
		return 0
	}
	return d
}

func init() {
	// 设置时区
	if tz := os.Getenv("TZ"); tz != "" {
		loc, err := time.LoadLocation(tz)
		if err == nil {
			time.Local = loc
		}
	}
	_ = fmt.Sprintf // 避免 fmt 未使用警告
}
