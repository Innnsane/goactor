package core

import (
	"context"
	"errors"
	"goactor/message/mm"
	"goactor/storage"
	"goactor/structs"
	"time"
)

const (
	ActorChannelCap int = 1024
	ActorDedupCap   int = 512
	AliveTime           = time.Second * 5
	SnapshotTime        = time.Second * 30
	MessageAdvanced     = 30
)

type IActor interface {
	structs.IId
	Start() error
	Stop()
	Mailbox() chan<- mm.Message
}

const (
	ActorStatusInit int8 = iota
	ActorStatusStarting
	ActorStatusRunning
	ActorStatusStopping
)

type IState any

type Actor[T IState] struct {
	id       string
	typ      string
	mailbox  chan mm.Message
	mailFull bool
	stop     chan struct{}
	shard    IShard

	// timer is not for logic itself, only a trigger
	// every time actor start should recheck and rebuild timer
	timer *Timer

	ctx         context.Context
	cancel      context.CancelFunc
	state       T
	version     int64
	handler     *Handlers[T]
	idleTime    time.Duration
	idleTimer   *time.Timer
	aliveTimer  *time.Timer
	dedup       *Dedup
	snapshotAt  time.Time
	acknowledge *Acknowledge
	status      *structs.Status[int8]
	store       storage.IStore
}

func NewActor[T IState](config ActorConfig) *Actor[T] {
	ctx, cancel := context.WithCancel(context.Background())
	actorConfigEnsure(&config)
	actor := &Actor[T]{
		id:          config.Id,
		typ:         config.Type,
		mailbox:     make(chan mm.Message, config.ChannelCap),
		stop:        make(chan struct{}, 1),
		shard:       config.Shard,
		timer:       NewTimer(),
		ctx:         ctx,
		cancel:      cancel,
		dedup:       NewDedup(config.DedupCap),
		acknowledge: NewAcknowledge(),
		status:      structs.NewStatus(ActorStatusInit),
		store:       config.Store,
	}
	return actor
}

type ActorConfig struct {
	Id   string
	Type string

	ChannelCap int
	DedupCap   int

	Shard IShard
	Store storage.IStore
}

func ActorConfigDefault() ActorConfig {
	return ActorConfig{
		ChannelCap: ActorChannelCap,
		DedupCap:   ActorDedupCap,
	}
}

func actorConfigEnsure(config *ActorConfig) {
	if config.ChannelCap <= 0 {
		config.ChannelCap = ActorChannelCap
	}
	if config.DedupCap <= 0 {
		config.DedupCap = ActorDedupCap
	}
}

func (a *Actor[T]) Id() string {
	return a.id
}

func (a *Actor[T]) Start() error {
	if !a.status.IsStatus(ActorStatusInit) {
		return errors.New("already started")
	}
	a.status.SetStatus(ActorStatusStarting)
	err := a.prepare()
	if err != nil {
		return err
	}
	err = a.beforeStart()
	if err != nil {
		return err
	}

	go func() {
		defer func() {
			msg := recover()
			if msg != nil {

			}
			// last snapshot
			a.finish()
			return
		}()

		a.status.SetStatus(ActorStatusRunning)

		for {

			select {
			case msg := <-a.mailbox:
				a.resetIdle()
				a.handle(msg)
			case <-a.idleTimer.C:
				a.resetIdle()
				a.snapshot()
				a.signalIdle()
			case <-a.aliveTimer.C:
				a.alive()
				a.signalAlive()
			case <-a.timer.Chan():
				a.handleTimerTrigger()
			case <-a.stop:
				a.startStopping()
				a.beforeStop()
				return
			}
		}
	}()

	a.afterStart()

	return nil
}

func (a *Actor[T]) Stop() {
	select {
	case a.stop <- struct{}{}:
		return
	default:
	}
}

func (a *Actor[T]) prepare() (err error) {
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	load, err := a.store.Load(ctx, a.id)
	if err != nil {
		// log
		return
	}
	a.state = load.State.(T)
	a.version = load.Version
	a.dedup.Restore(load.Dedup)
	return
}

func (a *Actor[T]) startStopping() {
	a.status.SetStatus(ActorStatusStopping)
}

func (a *Actor[T]) drain() {
	for {
		select {
		case task := <-a.mailbox:
			a.handle(task)
		default:
			return
		}
	}
}

func (a *Actor[T]) finish() {
	a.cancel()
	a.signalStopped(a.acknowledge.dead...)
}

func (a *Actor[T]) beforeStart() error {
	a.idleTimer = time.NewTimer(a.idleTime)
	a.aliveTimer = time.NewTimer(AliveTime)
	return nil
}

func (a *Actor[T]) afterStart() {
}

func (a *Actor[T]) beforeStop() {
	a.drain()
	a.snapshot()
}

func (a *Actor[T]) resetIdle() {
	a.idleTimer.Reset(a.idleTime)
}

func (a *Actor[T]) signalIdle() {
	a.signal(mm.CmdActorIdle, mm.ActorIdle{})
}

func (a *Actor[T]) alive() {
	now := Now()
	isAdvanced := a.acknowledge.TotalLength() > 0
	isAdvancedMuch := a.acknowledge.TotalLength() > MessageAdvanced
	isPastMuch := now.Sub(a.snapshotAt) > SnapshotTime
	if isAdvancedMuch || (isAdvanced && isPastMuch) {
		a.snapshot()
		a.snapshotAt = now
	}
	a.aliveTimer.Reset(AliveTime)
}

func (a *Actor[T]) signalAlive() {
	a.signal(mm.CmdActorAlive, mm.ActorAlive{
		Time: Now(),
	})
}

func (a *Actor[T]) signalStopped(messageIds ...string) {
	a.signal(mm.CmdActorStopped, mm.ActorStopped{
		DeadIds: messageIds,
	})
}

func (a *Actor[T]) signalAckMessage() {
	a.signal(mm.CmdActorAcknowledge, mm.ActorAcknowledge{})
}

func (a *Actor[T]) snapshot() {
	snapshot := mm.ActorSnapshot{
		ActorId: a.id,
		Version: a.version,
		State:   a.state,
		Dedup:   a.dedup.Ids(),
	}
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	_, err := a.store.Save(ctx, snapshot)
	if err != nil {
		// log
		return
	}

	// only snapshot is succeed
	acknowledge := a.acknowledge.Clone()
	a.signal(mm.CmdActorAcknowledge, acknowledge)
	a.acknowledge.Clear()
}

func (a *Actor[T]) signal(cmd string, payload any) {
	m := mm.Message{
		Sender: mm.MessageRef{
			Id:   a.id,
			Type: a.typ,
		},
		Receiver: mm.MessageRef{
			Id:   a.shard.Id(),
			Type: "shard",
		},
		Type:    mm.MessageTypeMemory,
		Command: cmd,
		Payload: payload,
	}

	// default behavior is blocking
	// and wait for node channel space
	select {
	case a.shard.InsideMailbox() <- m:
		return
	}
}

func (a *Actor[T]) Mailbox() chan<- mm.Message {
	return a.mailbox
}

func (a *Actor[T]) handleTimerTrigger() {
	if a.status.IsStatus(ActorStatusStopping) {
		return
	}

	now := NowUnix()
	for {
		item, ok := a.timer.Peek()
		if !ok || item.When > now {
			break
		}

		select {
		case a.mailbox <- item.Value:
			a.timer.Remove(item.Key)
		default:
			a.timer.RetryAfter(time.Second)
			return
		}
	}

	a.timer.Calibration()
	return
}

func (a *Actor[T]) AddTimer(key string, cmd string, payload any, when int64) {
	messageID := GenerateMessageID(key, a.id, a.id, uint64(when))
	message := mm.Message{
		Sender: mm.MessageRef{
			Id:   a.id,
			Type: a.typ,
		},
		Receiver: mm.MessageRef{
			Id:   a.id,
			Type: a.typ,
		},
		TraceId:   messageID,
		MessageId: messageID,
		Type:      mm.MessageTypeTimer,
		Command:   cmd,
		Payload:   payload,
	}
	a.timer.Add(key, message, when)
}

func (a *Actor[T]) handle(m mm.Message) {
	// TODO middlewares
	// TODO Prometheus

	switch m.Type {
	case mm.MessageTypeNetwork:
		a.handleNetwork(m)
	case mm.MessageTypeMemory:
		a.handleMemory(m)
	case mm.MessageTypeTimer:
		a.handleTimer(m)
	default:
		// error
	}
}

func (a *Actor[T]) handleNetwork(m mm.Message) {
	defer func() {
		msg := recover()
		if msg != nil {
			// log
			a.acknowledge.Dead(m.MessageId)
			panic(msg)
		}
	}()

	if a.dedup.Has(m.MessageId) {
		a.acknowledge.Ack(m.MessageId)
		return
	}
	handler, ok := a.handler.GetHandler(m.Command)
	if !ok {
		a.acknowledge.Dead(m.MessageId)
		return
	}
	ctx := NewContext(a, m)
	err := handler(ctx)
	if err != nil {
		a.acknowledge.NAckId(m.MessageId)
		nack := a.acknowledge.nack.GetDefault(m.MessageId)
		if nack.retry >= 3 {
			a.acknowledge.Dead(m.MessageId)
		}
		// log
		return
	}

	a.dedup.Add(m.MessageId)
	a.acknowledge.Ack(m.MessageId)
}

func (a *Actor[T]) handleMemory(m mm.Message) {
}

func (a *Actor[T]) handleTimer(m mm.Message) {
	handler, ok := a.handler.GetHandler(m.Command)
	if !ok {
		// logger
		return
	}
	ctx := NewContext(a, m)
	err := handler(ctx)
	_ = err
	// logger
}
