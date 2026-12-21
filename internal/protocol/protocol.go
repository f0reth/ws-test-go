package protocol

const (
	MaxEchoBytes    = 64 << 10
	MaxEchoInFlight = 8

	STOMPSubprotocol = "v12.stomp"
	TimeTopic        = "/topic/time"
)
