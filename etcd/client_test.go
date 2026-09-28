// Copyright (c) 2026 Innnsane. All rights reserved.
// Author: Innnsane
// Co-Author: OpenAI Codex

package etcd

import (
	"context"
	"errors"
	"reflect"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestNew(t *testing.T) {
	client := &clientv3.Client{} // New 不执行 I/O。
	for _, prefix := range []string{"", "/", "//", "relative", "/a/../b", "/a//b", "/a/./b", " /a", "/a\x00"} {
		if _, err := New(client, prefix); !errors.Is(err, ErrInvalid) {
			t.Errorf("prefix %q: %v", prefix, err)
		}
	}
	if _, err := New(nil, "/test"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	e, err := New(client, "/goactor/test/")
	if err != nil || e.prefix != "/goactor/test/" {
		t.Fatalf("New: %#v, %v", e, err)
	}
	if e.shardKey("owners", 2147483647) != "/goactor/test/owners/2147483647" {
		t.Fatal("shard ID truncated")
	}
}

func TestCanceledOperationsDoNotUseClient(t *testing.T) {
	e := &Etcd{prefix: "/test/"} // 如果调用到 client 会 panic。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	owner := Ownership{NodeID: "node", LeaseID: 1, Epoch: 10}
	tests := map[string]func() error{
		"session":            func() error { _, err := e.NewSession(ctx, 5); return err },
		"register":           func() error { return e.RegisterNode(ctx, 1, Node{ID: "node"}) },
		"unregister":         func() error { return e.UnregisterNode(ctx, 1) },
		"controller":         func() error { _, err := e.AcquireController(ctx, "node", 1); return err },
		"release controller": func() error { return e.ReleaseController(ctx, owner) },
		"assign":             func() error { return e.SetAssignments(ctx, owner, Assignment{ShardID: 1, NodeID: "node"}) },
		"claim":              func() error { _, err := e.ClaimShard(ctx, 1, "node", 1); return err },
		"release":            func() error { return e.ReleaseShard(ctx, 1, owner) },
		"state":              func() error { _, err := e.State(ctx); return err },
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			if err := run(); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestInvalidOperationsDoNotUseClient(t *testing.T) {
	e := &Etcd{prefix: "/test/"}
	ctx := context.Background()
	owner := Ownership{NodeID: "node", LeaseID: 1, Epoch: 10}
	tests := map[string]func() error{
		"session TTL":        func() error { _, err := e.NewSession(ctx, 0); return err },
		"node path":          func() error { return e.RegisterNode(ctx, 1, Node{ID: "../node"}) },
		"lease":              func() error { return e.RegisterNode(ctx, 0, Node{ID: "node"}) },
		"revoke":             func() error { return e.UnregisterNode(ctx, 0) },
		"controller":         func() error { _, err := e.AcquireController(ctx, "", 1); return err },
		"release controller": func() error { return e.ReleaseController(ctx, Ownership{}) },
		"duplicate assignment": func() error {
			return e.SetAssignments(ctx, owner, Assignment{ShardID: 1}, Assignment{ShardID: 1})
		},
		"negative assignment": func() error { return e.SetAssignments(ctx, owner, Assignment{ShardID: -1}) },
		"bad target":          func() error { return e.SetAssignments(ctx, owner, Assignment{NodeID: "/"}) },
		"claim":               func() error { _, err := e.ClaimShard(ctx, -1, "node", 1); return err },
		"release":             func() error { return e.ReleaseShard(ctx, -1, owner) },
		"epoch":               func() error { return e.ReleaseShard(ctx, 1, Ownership{NodeID: "node", LeaseID: 1}) },
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			if err := run(); !errors.Is(err, ErrInvalid) {
				t.Fatal(err)
			}
		})
	}
}

func TestOwnerChecks(t *testing.T) {
	owner := Ownership{NodeID: "node", LeaseID: 12, Epoch: 34}
	checks := ownerChecks("/test/owners/0", owner)
	if len(checks) != 3 {
		t.Fatal(checks)
	}
	for _, check := range checks {
		if string(check.KeyBytes()) != "/test/owners/0" || check.GetCompare().GetResult() != pb.Compare_EQUAL {
			t.Fatalf("unexpected comparison: %v", check.GetCompare())
		}
	}
	if checks[0].GetCompare().GetTarget() != pb.Compare_CREATE || checks[0].GetCompare().GetCreateRevision() != 34 ||
		checks[1].GetCompare().GetTarget() != pb.Compare_LEASE || checks[1].GetCompare().GetLease() != 12 ||
		checks[2].GetCompare().GetTarget() != pb.Compare_VALUE || string(checks[2].ValueBytes()) != "node" {
		t.Fatal("ownership check must include epoch, lease and node")
	}
}

func TestDecodeState(t *testing.T) {
	e := &Etcd{prefix: "/test/"}
	result := &clientv3.GetResponse{
		Header: &pb.ResponseHeader{Revision: 100},
		Kvs: []*mvccpb.KeyValue{
			{Key: []byte("/test/nodes/a"), Value: []byte(`{"id":"a","address":"localhost:1234"}`), Lease: 9},
			{Key: []byte("/test/controller"), Value: []byte("a"), Lease: 9, CreateRevision: 20},
			{Key: []byte("/test/assignments/0"), Value: []byte("b")},
			{Key: []byte("/test/owners/0"), Value: []byte("a"), Lease: 9, CreateRevision: 30},
		},
	}
	state, err := e.decodeState(result)
	if err != nil {
		t.Fatal(err)
	}
	want := State{
		Revision:    100,
		Nodes:       map[string]Node{"a": {ID: "a", Address: "localhost:1234", LeaseID: 9}},
		Controller:  &Ownership{NodeID: "a", LeaseID: 9, Epoch: 20},
		Assignments: map[int32]string{0: "b"},
		Owners:      map[int32]Ownership{0: {NodeID: "a", LeaseID: 9, Epoch: 30}},
	}
	if !reflect.DeepEqual(state, want) {
		t.Fatalf("got %#v, want %#v", state, want)
	}
}

func TestDecodeStateRejectsCorruptRecords(t *testing.T) {
	e := &Etcd{prefix: "/test/"}
	for _, kv := range []*mvccpb.KeyValue{
		{Key: []byte("/test/nodes/a"), Value: []byte("{")},
		{Key: []byte("/test/nodes/a"), Value: []byte(`{"id":"b"}`), Lease: 1},
		{Key: []byte("/test/nodes/a"), Value: []byte(`{"id":"a"}`)},
		{Key: []byte("/test/controller"), Value: []byte("a"), CreateRevision: 1},
		{Key: []byte("/test/owners/0"), Value: []byte("a"), Lease: 1},
		{Key: []byte("/test/assignments/-1"), Value: []byte("a")},
		{Key: []byte("/test/assignments/2147483648"), Value: []byte("a")},
		{Key: []byte("/test/assignments/01"), Value: []byte("a")},
		{Key: []byte("/test/assignments/1")},
		{Key: []byte("/test/unknown"), Value: []byte("a")},
	} {
		t.Run(string(kv.Key)+string(kv.Value), func(t *testing.T) {
			state, err := e.decodeState(&clientv3.GetResponse{
				Header: &pb.ResponseHeader{Revision: 100}, Kvs: []*mvccpb.KeyValue{kv},
			})
			if err == nil || state.Nodes != nil {
				t.Fatalf("corrupt snapshot must fail as a whole: %#v, %v", state, err)
			}
		})
	}
}
