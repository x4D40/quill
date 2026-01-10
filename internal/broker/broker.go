package broker

import (
	"fmt"

	"github.com/panjf2000/gnet/v2"
	"github.com/x4D40/quill/internal/storage"
	"github.com/x4D40/quill/internal/syncx"
)


type Message struct {

}

type cursor struct {
	topic string
	highWatermark storage.RecordID // last record sent to client
	lowWatermark storage.RecordID // last record acked from client
}

type connection struct {
	subscriptions map[string]cursor
	conn gnet.Conn
	ring syncx.MPSCRing[[]byte]
}

type Broker struct {
	*gnet.BuiltinEventEngine
	*storage.Writer

}



func (b *Broker) OnBoot(_ gnet.Engine) (action gnet.Action) {
	fmt.Print("Server ready")
	return gnet.None
}

func (b *Broker) OnTraffic(c gnet.Conn) (gnet.Action) {
	return gnet.None
}