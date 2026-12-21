# ws-test

WebSocket のサーバーとクライアント。

| パス | 通信 | 内容 |
| --- | --- | --- |
| `/echo` | 双方向 | 受信したメッセージを並列に処理して返す（1接続あたり同時に8件、1件 64 KiB まで。超えると切断。返信は順不同） |
| `/time` | サーバーからのみ | 1秒ごとに現在時刻を送る（クライアントが送信すると切断） |
| `/stomp` | サーバーからのみ | STOMP 1.2 で `/topic/time` の購読者に1秒ごとに現在時刻を配信する（1接続1購読）。クライアントは受信データを並列に処理する（同時に8件まで、完了は順不同。処理待ちが256件を超えた分は破棄）。処理に成功したものから1件ずつ ack を返す |

```sh
go run ./cmd/server       # localhost:8080 で待ち受け
go run ./cmd/client echo  # 入力した行を送信し、返信を表示（Ctrl+Z → Enter か Ctrl+C で終了）
go run ./cmd/client time  # 時刻を受信し続ける（Ctrl+C で終了）
go run ./cmd/client stomp # STOMP で時刻を受信して処理し続ける（Ctrl+C で終了）
go test ./...
```

受信データの処理は、`/echo` は `cmd/server/main.go`、`/stomp` は `cmd/client/main.go` の `process` に書く。`/stomp` のデータから一意な値を取り出す処理は、同じファイルの `dedupKey` に書く。

STOMP クライアントは `internal/stompclient` にあり、接続先・購読先・処理を渡して使う。

```go
cfg := stompclient.DefaultConfig()
cfg.Concurrency = 16 // 変更したい項目だけ上書きする
cfg.DedupKey = func(msg *stomp.Message) (string, error) { // 同じ値を返すデータは一度しか処理しない
	return string(msg.Body), nil // 時刻をそのまま使う。JSON なら、デコードして ID などを返す
}
client, err := stompclient.New("ws://localhost:8080/stomp", "/topic/time", func(msg *stomp.Message) error {
	_, err := fmt.Printf("%s\n", msg.Body)
	return err // エラーならログに出し、ack を返さない
}, cfg)
if err != nil { // 設定値が不正
	log.Fatal(err)
}
client.Run(ctx) // ctx がキャンセルされるまで受信する
```

- サーバーは Ctrl+C を受けると、処理中のメッセージに返信してから切断する（最大30秒。もう一度 Ctrl+C で即終了）。
- サーバーは、クライアントが受信を止めて1件の送信に10秒以上かかると切断する。
- クライアントは切断されると0.5〜30秒の間隔（失敗するたびに延長し、接続が30秒以上続いたら戻す）で再接続する。返信待ちだったメッセージは再送しない。
- `echo` は入力が終わると、未送信の行がなければ再接続せずに終了する。64 KiB を超える行があれば、そこで入力を終える。
- STOMP クライアントは切断されても受信済みデータの処理を続け、Ctrl+C では処理中のものの完了を待って ack を返してから切断する（処理待ちのものは破棄。もう一度 Ctrl+C で即終了）。切断中に配信されたデータは受け取れない。
- STOMP クライアントは、破棄したデータ、処理がエラーになったデータ、処理が終わる前に接続が切れたデータには ack を返さない。未 ack のデータを再送するサーバーでは、同じデータが再び届くことがある。
- STOMP クライアントは、`DedupKey` を設定すると、処理に成功したデータが再び届いても処理せずに ack だけを返す（処理中なら終わるのを待つ。処理に失敗していれば処理し直す）。覚えているのは処理に成功してから10分間（`DedupTTL`）で、再起動すると忘れる。
- STOMP クライアントは、他に送るものがなければ10秒ごとに heart-beat を送る。
