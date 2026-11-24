package core

import (
	"goactor/message/mm"
	"goactor/structs"
	"slices"
)

type Acknowledge struct {
	ack  []string
	dead []string
	nack *structs.Map[string, AcknowledgeNack]
}

type AcknowledgeNack struct {
	retry int8
	meet  bool
}

func NewAcknowledge() *Acknowledge {
	return &Acknowledge{
		ack:  make([]string, 0, 30),
		dead: make([]string, 0),
		nack: structs.NewMap[string, AcknowledgeNack](0),
	}
}

func (a *Acknowledge) Ack(id string) {
	a.ack = append(a.ack, id)
	a.nack.Del(id)
	slices.DeleteFunc(a.dead, func(s string) bool {
		return s == id
	})
}

func (a *Acknowledge) NAckId(id string) int8 {
	nack, ok := a.nack.Get(id)
	if !ok {
		nack = AcknowledgeNack{
			retry: 0,
			meet:  true,
		}
	}
	nack.retry++
	nack.meet = true
	a.nack.AddOrUpdate(id, nack)

	// delete others including ack and dead
	slices.DeleteFunc(a.ack, func(s string) bool {
		return s == id
	})
	slices.DeleteFunc(a.dead, func(s string) bool {
		return s == id
	})
	return nack.retry
}

func (a *Acknowledge) Dead(id string) {
	a.dead = append(a.dead, id)
	a.nack.Del(id)
	slices.DeleteFunc(a.ack, func(s string) bool {
		return s == id
	})
}

func (a *Acknowledge) TotalLength() int {
	return len(a.ack) + len(a.dead) + a.nack.Length()
}

func (a *Acknowledge) Clear() {
	a.ack = make([]string, 0, 30)
	a.dead = make([]string, 0)
	for messageId, nack := range a.nack.Map() {
		nack.meet = false
		a.nack.AddOrUpdate(messageId, nack)
	}
}

func (a *Acknowledge) Clone() mm.ActorAcknowledge {
	ret := mm.ActorAcknowledge{
		AckIds:  slices.Clone(a.ack),
		NAckIds: make([]string, 0, a.nack.Length()),
		DeadIds: slices.Clone(a.dead),
	}
	for messageId, nack := range a.nack.Map() {
		if nack.meet {
			ret.NAckIds = append(ret.NAckIds, messageId)
		}
	}
	return ret
}
