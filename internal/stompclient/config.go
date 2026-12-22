package stompclient

import (
	"time"

	"github.com/go-stomp/stomp/v3"
)

const (
	connectTimeout    = 10 * time.Second
	writeTimeout      = 10 * time.Second // 1回の書き込みの上限
	heartBeatInterval = 10 * time.Second // サーバーが求めなければ送らない
	readTimeout       = 10 * time.Second
	disconnectTimeout = 5 * time.Second
)

type Config struct {
	Concurrency int
	QueueSize   int

	// 処理成功から再送分の処理開始までの時間（キューの待ち時間を含む）より長くする。
	DedupTTL time.Duration

	ConnOpts []func(*stomp.Conn) error
}

func DefaultConfig() Config {
	return Config{
		Concurrency: 8,
		QueueSize:   256,
		DedupTTL:    10 * time.Minute,
	}
}
