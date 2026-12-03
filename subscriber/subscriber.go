package subscriber

import "hp_go/protocol"


type Subscriber struct {
	Queue chan protocol.Message
}