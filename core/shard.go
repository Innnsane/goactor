package core

import (
	"context"
	"goactor/message/mm"
	"goactor/mq"
	"goactor/storage"
	"goactor/structs"
	"time"
)

type IShard interface {
	structs.IId
	Start() error
	Stop()
	InsideMailbox() chan<- mm.Message
}

type Shard struct {
	id             string
	actors         *structs.Map[string, *ShardActor]
	insideMailbox  chan mm.Message
	outsideMailbox chan mq.IDelivery
	factory        *Factory
	stopSignal     chan struct{}
	endSignal      chan struct{}
	finishSignal   chan struct{}
	endTimer       *time.Timer
	consumer       mq.IConsumer
	consumeCancel  context.CancelFunc
	store          storage.IStore
	stopping       bool
}

func NewShard(parent context.Context) *Shard {
	return &Shard{
		actors:         structs.NewMap[string, *ShardActor](0),
		insideMailbox:  make(chan mm.Message, NodeChannelCapacity),
		outsideMailbox: make(chan mq.IDelivery, NodeChannelCapacity),
		factory:        NewFactory(),
		stopSignal:     make(chan struct{}),
		endSignal:      make(chan struct{}),
		finishSignal:   make(chan struct{}),
		stopping:       false,
	}
}

func (s *Shard) Id() string {
	return s.id
}

func (s *Shard) InsideMailbox() chan<- mm.Message {
	return s.insideMailbox
}

func (s *Shard) Start() (err error) {
	err = s.beforeStart()
	if err != nil {
		return
	}

	go func() {
		defer func() {
			msg := recover()
			if msg != nil {

			}
			s.finish()
		}()

		for {
			select {
			case msg := <-s.insideMailbox:
				s.handleInside(msg)
			case msg := <-s.outsideMailbox:
				s.handleOutside(msg)
			case <-s.stopSignal:
				s.beforeStop()
			case <-s.endSignal:
				s.afterStop()
				return
			}
		}
	}()

	return nil
}

func (s *Shard) Stop() {
	select {
	case <-s.endSignal:
	default:
		close(s.endSignal)
	}
}

func (s *Shard) Done() <-chan struct{} {
	return s.finishSignal
}

func (s *Shard) beforeStart() error {
	s.startConsume()
	return nil
}

func (s *Shard) startConsume() {
	ctx, cancel := context.WithCancel(context.Background())
	s.consumeCancel = cancel
	go func() {
		defer s.consumeCancel()
		for {
			delivery, err := s.consumer.Receive(ctx)
			if err != nil {
				// logger
				continue
			}
			select {
			case <-ctx.Done():
				return
			case s.outsideMailbox <- delivery:
			}
		}
	}()
}

func (s *Shard) beforeStop() {
	s.stopping = true
	s.consumeCancel()
	for actorId := range s.actors.Map() {
		s.stopActor(actorId)
	}
	s.handleEnding()
	s.endTimer = time.AfterFunc(NodeStopTimeout, func() {
		s.end()
	})
}

func (s *Shard) afterStop() {
	s.endTimer.Stop()
}

func (s *Shard) finish() {
	// delete all resources
	err := s.consumer.Close()
	if err != nil {
		// log
	}
	close(s.finishSignal)
}

func (s *Shard) end() {
	select {
	case <-s.endSignal:
	default:
		close(s.endSignal)
	}
}

func (s *Shard) handleEnding() {
	if s.actors.Length() == 0 {
		s.end()
		return
	}
}

func (s *Shard) handleInside(message mm.Message) {
	actorId := message.Sender.Id
	payload := message.Payload

	switch message.Command {
	case mm.CmdActorIdle:
		s.receiveIdle(actorId, payload.(mm.ActorIdle))
	case mm.CmdActorAcknowledge:
		s.receiveAcknowledge(actorId, payload.(mm.ActorAcknowledge))
	case mm.CmdActorAlive:
		s.receiveAlive(actorId, payload.(mm.ActorAlive))
	case mm.CmdActorStopped:
		s.receiveStopped(actorId, payload.(mm.ActorStopped))
	default:
		// logger
	}
}

func (s *Shard) handleOutside(delivery mq.IDelivery) {
	message, err := delivery.Message()
	if err != nil {
		// log
		_ = s.deliveryDead(delivery)
		return
	}

	actorId := message.Receiver.Id
	actor, exist := s.actors.Get(actorId)
	if !exist {
		actor, err = s.startActor(message.Receiver)
		if err != nil {
			// log
			_ = s.deliveryDead(delivery)
			return
		}
	}

	// if actor's channel is full, nak it
	select {
	case actor.Mailbox() <- message:
		actor.addPending(message.MessageId, delivery)
		actor.decNack()
	default:
		s.deliveryFull(actor, delivery)
	}
}

func (s *Shard) deliveryDead(msg mq.IDelivery) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := msg.DeadLetter(ctx, "message")
	if err != nil {
		// log
	}
	return err
}

func (s *Shard) deliveryFull(actor *ShardActor, msg mq.IDelivery) {
	actor.addNack()
	if !actor.isNackBalance() || !actor.isAlive() {
		_ = s.deliveryDead(msg)
		return
	}

	// 1s - 5s - 30s - 3min - 1hour
	err := msg.Nack()
	if err != nil {
		// log
		_ = s.deliveryDead(msg)
		return
	}
}

func (s *Shard) receiveIdle(actorId string, message mm.ActorIdle) {
	s.stopActor(actorId)
}

func (s *Shard) receiveAlive(actorId string, message mm.ActorAlive) {
	actor, ok := s.actors.Get(actorId)
	if !ok {
		return
	}
	actor.keepAlive = message.Time
}

func (s *Shard) receiveStopped(actorId string, message mm.ActorStopped) {
	actor, ok := s.actors.Get(actorId)
	if !ok {
		return
	}

	// there still some delivery not handled after actor stop, restart it
	actor.consumePending(message.DeadIds, func(delivery mq.IDelivery) error {
		return s.deliveryDead(delivery)
	})
	actor.consumePending(actor.pending.Keys(), func(delivery mq.IDelivery) error {
		return delivery.Nack()
	})

	s.actors.Del(actorId)

	// shard is stopping, wait for all actor stop
	if s.stopping {
		s.handleEnding()
		return
	}
}

func (s *Shard) receiveAcknowledge(actorId string, message mm.ActorAcknowledge) {
	actor, ok := s.actors.Get(actorId)
	if !ok {
		return
	}
	actor.consumePending(message.AckIds, func(delivery mq.IDelivery) error {
		return delivery.Ack()
	})
	actor.consumePending(message.NAckIds, func(delivery mq.IDelivery) error {
		return delivery.Nack()
	})
	actor.consumePending(message.DeadIds, func(delivery mq.IDelivery) error {
		return s.deliveryDead(delivery)
	})
	// left message
}

func (s *Shard) startActor(ref mm.MessageRef) (newActor *ShardActor, err error) {
	config := ActorConfigDefault()
	config.Id = ref.Id
	config.Type = ref.Type
	config.Shard = s
	config.Store = s.store

	actor, err := s.factory.New(config)
	if err != nil {
		// log
		return
	}
	err = actor.Start()
	if err != nil {
		// log
		return
	}

	newActor = NewNodeActor(actor)
	s.actors.AddOrUpdate(ref.Id, newActor)
	return
}

func (s *Shard) stopActor(actorId string) {
	actor, exist := s.actors.Get(actorId)
	if !exist {
		return
	}
	actor.stopping = true
	actor.Stop()
}
