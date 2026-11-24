package core

import (
	"goactor/structs"
	"time"
)

const (
	SnapShotDuration    = time.Minute
	NodeChannelCapacity = 1024
	NodeStopTimeout     = time.Second * 10
)

type INode interface {
	structs.IId
}

type Node struct {
	id             string
	registerShards *structs.Set[int32]
	shards         *structs.Map[int32, *Shard]
}

func NewNode(id string) *Node {
	return &Node{
		id:             id,
		registerShards: structs.NewSet[int32](0),
		shards:         structs.NewMap[int32, *Shard](0),
	}
}

func (n *Node) Id() string {
	return n.id
}

func (n *Node) Start() {
	err := n.beforeStart()
	if err != nil {
		return
	}

	go func() {
		defer func() {
			msg := recover()
			if msg != nil {
				// log
			}
		}()

		for {
			select {}
		}
	}()
}

func (n *Node) beforeStart() error {
	return nil
}

func (n *Node) stop() {
	for _, shard := range n.shards.Map() {
		shard.Stop()
	}
	for _, shard := range n.shards.Map() {
		<-shard.Done()
	}
}

func (n *Node) startShard() {

}

func (n *Node) stopShard() {

}
