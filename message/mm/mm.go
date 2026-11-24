package mm

import "time"

const (
	CmdActorSnapshot    = "actor/snapshot"
	CmdActorAcknowledge = "actor/acknowledge"
	CmdActorIdle        = "actor/idle"
	CmdActorAlive       = "actor/alive"
	CmdActorReady       = "actor/ready"
	CmdActorStopped     = "actor/stopped"
	CmdActorKilled      = "actor/killed"
)

type ActorSnapshot struct {
	ActorId   string
	ActorType string
	Version   int64
	Offset    int64
	State     any
	Dedup     []string
}

type ActorAcknowledge struct {
	AckIds  []string
	NAckIds []string
	DeadIds []string
}

type ActorIdle struct {
}

type ActorAlive struct {
	Time time.Time
}

type ActorReady struct {
}

type ActorStopped struct {
	DeadIds []string
}
