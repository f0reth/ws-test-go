package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/go-stomp/stomp/v3"
)

const (
	stompSubprotocol = "v12.stomp"
	timeTopic        = "/topic/time"
	maxTasks         = 8   // 同時処理数
	maxQueued        = 256 // 処理待ちの上限。超えた分は破棄する

	// サーバーからの heart-beat もデータもこの時間（+ライブラリの猶予5秒）届かなければ切断とみなす。
	stompReadTimeout       = 10 * time.Second
	stompDisconnectTimeout = 5 * time.Second
)

// process は STOMP で受信したデータを処理する。時間のかかる処理はここに書く。
// 切断や終了の操作があっても中断されず、最後まで実行される。
func process(body []byte) {
	fmt.Printf("%s\n", body)
}

// runStomp は ctx がキャンセルされるまで受信し、処理中のメッセージの完了を待ってから戻る。
// 処理は接続が切れても続く。処理待ちのメッセージは ctx がキャンセルされると破棄する。
func runStomp(ctx context.Context, url string, process func([]byte)) {
	queue := make(chan []byte, maxQueued)
	var workers sync.WaitGroup
	for range maxTasks {
		workers.Go(func() {
			for body := range queue {
				if ctx.Err() != nil {
					return
				}
				process(body)
			}
		})
	}
	run(ctx, url, func(conn *websocket.Conn) error {
		return receiveStomp(ctx, conn, queue)
	}, stompSubprotocol)
	close(queue)
	log.Print("waiting for running tasks")
	workers.Wait()
}

// receiveStomp は topic を購読し、受信したメッセージを queue に入れる。
// queue が一杯なら破棄する。受信を止めて待つと、その間の切断を検知できないため。
func receiveStomp(ctx context.Context, ws *websocket.Conn, queue chan<- []byte) error {
	defer ws.CloseNow()

	// 通信中に ctx がキャンセルされると正常に切断できないので、通信には別の Context を使う。
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	conn, err := connectStomp(ctx, websocket.NetConn(connCtx, ws, websocket.MessageText))
	if err != nil {
		return err
	}
	defer conn.MustDisconnect()

	sub, err := conn.Subscribe(timeTopic, stomp.AckAuto)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return disconnectStomp(conn, sub)
		case msg := <-sub.C:
			if msg.Err != nil {
				return msg.Err
			}
			select {
			case queue <- msg.Body:
			default:
				log.Print("queue is full; message dropped")
			}
		}
	}
}

func connectStomp(ctx context.Context, conn net.Conn) (*stomp.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	return stomp.ConnectWithContext(ctx, conn,
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.HeartBeat(0, stompReadTimeout),
		stomp.ConnOpt.DisconnectReceiptTimeout(stompDisconnectTimeout))
}

func disconnectStomp(conn *stomp.Conn, sub *stomp.Subscription) error {
	// 受信を止めると切断の応答も受け取れないので、届いたメッセージは読み捨てる。
	go func() {
		for range sub.C {
		}
	}()
	return conn.Disconnect()
}
