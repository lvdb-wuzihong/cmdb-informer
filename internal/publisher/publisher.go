package publisher

import (
	"github.com/cmdb-informer/cmdb-informer/internal/message"
)

// Publisher 消息发布者接口
type Publisher interface {
	// Publish 发布单条消息
	Publish(msg message.MQMessage) error
	// Close 关闭发布者
	Close() error
}
