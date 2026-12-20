// Package protocol はクライアントとサーバーが共有する通信仕様を定義する。
package protocol

const (
	MaxEchoBytes    = 64 << 10 // 1メッセージの上限
	MaxEchoInFlight = 8        // 1接続で同時に返信を待てる件数

	STOMPSubprotocol = "v12.stomp"
	TimeTopic        = "/topic/time"
)
