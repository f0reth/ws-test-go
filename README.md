# ws-test

WebSocket のサーバーとクライアント。

| パス | 通信 | 内容 |
| --- | --- | --- |
| `/echo` | 双方向 | 受信したメッセージを並列に処理して返す（1接続あたり同時に8件、1件 64 KiB まで。超えると切断。返信は順不同） |
| `/time` | サーバーからのみ | 1秒ごとに現在時刻を送る（クライアントが送信すると切断） |
| `/stomp` | サーバーからのみ | STOMP 1.2 で `/topic/time` の購読者に1秒ごとに現在時刻を配信する（1接続1購読）。クライアントは受信データを並列に処理する（同時に8件まで、完了は順不同。処理待ちが256件を超えた分は破棄）。処理に成功したら ACK、失敗かキュー超過なら NACK を1件ずつ返す |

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
cfg.DedupKey = func(msg *stomp.Message) (string, error) { // 処理に成功したキーは TTL 内の再処理を省く
	return msg.Header.Get("message-id"), nil // 再送時も同じ ID が届くことが前提
}
client, err := stompclient.New("ws://localhost:8080/stomp", "/topic/time", func(msg *stomp.Message) error {
	_, err := fmt.Printf("%s\n", msg.Body)
	return err // エラーならログに出し、NACK を返す
}, cfg)
if err != nil { // 設定値が不正
	log.Fatal(err)
}
client.Run(ctx) // ctx がキャンセルされるまで受信する
```

- サーバーは Ctrl+C を受けると、処理中のメッセージに返信してから切断する（最大30秒。もう一度 Ctrl+C で即終了）。
- サーバーは、クライアントが受信を止めて1件の送信に10秒以上かかると切断する。
- クライアントは切断されると0.5〜30秒の間隔（失敗するたびに延長し、接続が30秒以上続いたら戻す）で再接続する。返信待ちだったメッセージは再送しない。
- `echo` と `time` は標準出力への書き込みに失敗するとログを出して終了する。
- `echo` は入力が終わると、未送信の行がなければ再接続せずに終了する。64 KiB を超える行があれば、そこで入力を終える。
- STOMP クライアントは切断されても受信済みデータの処理を続け、Ctrl+C では処理中のものの完了を待って ack を返してから切断する（処理待ちのものは破棄。もう一度 Ctrl+C で即終了）。切断中に配信されたデータは受け取れない。
- STOMP クライアントは、処理がエラーになったデータと、処理待ちの上限を超えて破棄したデータに NACK を返す。切断時に未送信の NACK は破棄する。その後の扱い（再送、破棄など）はサーバー次第で、すぐに再送するサーバーでは失敗と再送を繰り返すことがあるため、再送の間隔や回数はサーバー側で制限する。
- STOMP クライアントは、処理が終わる前に接続が切れたデータと、Ctrl+C で破棄したデータには何も返さない。未応答のデータを再送するサーバーでは、同じデータが再び届くことがある。
- STOMP クライアントは、`DedupKey` を設定すると、処理に成功したデータが再び届いても処理せずに ACK だけを返す（ワーカーがキューから取り出した時点で同じキーを処理中なら結果を共有し、すでに失敗していれば再度処理する）。覚えているのは処理に成功してから10分間（`DedupTTL`）で、再起動すると忘れる。再送分がキューで待つ時間も含めて TTL を設定する。
- STOMP クライアントは、サーバーから要求された場合に heart-beat を送る（既定の最短間隔は10秒）。このサーバーは接続後10秒以内に CONNECT または STOMP を受け取れなければ切断し、以降はクライアントに heart-beat を要求しない。
