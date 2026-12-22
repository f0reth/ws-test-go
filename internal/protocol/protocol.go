package protocol

import "time"

const (
	MaxEchoBytes    = 64 << 10
	MaxEchoInFlight = 8

	STOMPSubprotocol = "v12.stomp"
	TimeTopic        = "/topic/time"
)

// TimeTopic で配信する JSON。
type TimeMessage struct {
	ID   string    `json:"id"` // メッセージごとに一意で、再送時も変わらない
	Time time.Time `json:"time"`
}
