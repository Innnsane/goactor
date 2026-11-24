package core

import (
	"goactor/message/mm"
	"goactor/mq"
	"goactor/structs"
	"time"
)

type ShardActor struct {
	IActor
	keepAlive  time.Time
	snapshot   *structs.BoolValue[mm.ActorSnapshot]
	pending    *structs.Map[string, []mq.IDelivery]
	stopping   bool
	ackBalance int64
}

func NewNodeActor(actor IActor) *ShardActor {
	return &ShardActor{
		IActor:     actor,
		keepAlive:  Now(),
		snapshot:   structs.NewBoolValue[mm.ActorSnapshot](),
		pending:    structs.NewMap[string, []mq.IDelivery](0),
		stopping:   false,
		ackBalance: 0,
	}
}

func (s *ShardActor) addNack() int64 {
	s.ackBalance++
	return s.ackBalance
}

func (s *ShardActor) decNack() int64 {
	if s.ackBalance == 0 {
		return 0
	}
	s.ackBalance--
	return s.ackBalance
}

func (s *ShardActor) isNackBalance() bool {
	return s.ackBalance < 10
}

func (s *ShardActor) isAlive() bool {
	return Now().Sub(s.keepAlive) < (time.Second * 30)
}

func (s *ShardActor) addPending(messageId string, delivery mq.IDelivery) {
	deliveries, ok := s.pending.Get(messageId)
	if !ok {
		deliveries = make([]mq.IDelivery, 0, 1)
	}
	deliveries = append(deliveries, delivery)
	s.pending.AddOrUpdate(messageId, deliveries)
}

func (s *ShardActor) getPending(messageId string) ([]mq.IDelivery, bool) {
	return s.pending.Get(messageId)
}

func (s *ShardActor) delPending(messageId ...string) {
	for _, id := range messageId {
		s.pending.Del(id)
	}
}

func (s *ShardActor) consumePending(messageIds []string, f func(mq.IDelivery) error) {
	for _, messageId := range messageIds {
		pending, b := s.getPending(messageId)
		if !b {
			continue
		}
		s.delPending(messageId)

		for _, delivery := range pending {
			err := f(delivery)
			if err != nil {
				// log
				continue
			}
		}
	}
}
