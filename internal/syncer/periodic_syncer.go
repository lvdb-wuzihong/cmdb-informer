package syncer

import (
	"context"
	"log/slog"
	"time"

	"github.com/cmdb-informer/cmdb-informer/internal/message"
)

// PeriodicSyncer 定期全量校验同步器
type PeriodicSyncer struct {
	fullSyncer *FullSyncer
	interval   time.Duration
	resources  []string
}

// NewPeriodicSyncer 创建定期全量校验同步器
func NewPeriodicSyncer(
	fullSyncer *FullSyncer,
	interval time.Duration,
	resources []string,
) *PeriodicSyncer {
	return &PeriodicSyncer{
		fullSyncer: fullSyncer,
		interval:   interval,
		resources:  resources,
	}
}

// Start 启动定期全量校验
func (p *PeriodicSyncer) Start(ctx context.Context) {
	slog.Info("启动定期全量校验",
		"cluster_id", p.fullSyncer.clusterID,
		"interval", p.interval,
	)

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("定期全量校验已停止", "cluster_id", p.fullSyncer.clusterID)
			return
		case <-ticker.C:
			slog.Info("开始定期全量校验", "cluster_id", p.fullSyncer.clusterID)
			if err := p.fullSyncer.Sync(ctx, message.SyncTypePeriodic, p.resources); err != nil {
				slog.Error("定期全量校验失败",
					"error", err,
					"cluster_id", p.fullSyncer.clusterID,
				)
				// 继续下一次，不退出
			}
		}
	}
}
