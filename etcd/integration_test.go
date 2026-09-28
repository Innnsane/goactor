// Copyright (c) 2026 Innnsane. All rights reserved.
// Author: Innnsane
// Co-Author: OpenAI Codex

package etcd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// 显式设置 ETCD_TEST_ENDPOINT 才连接服务；只使用随机测试前缀和自己创建的 lease。
func TestIntegration(t *testing.T) {
	endpoint := os.Getenv("ETCD_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("set ETCD_TEST_ENDPOINT to run against a disposable etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 3 * time.Second})
	mustOK(t, err)
	t.Cleanup(func() { _ = client.Close() })
	prefix := fmt.Sprintf("/goactor-test/%d-%d", os.Getpid(), time.Now().UnixNano())
	e, err := New(client, prefix)
	mustOK(t, err)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_, err := client.Delete(cleanup, prefix+"/", clientv3.WithPrefix())
		if err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	newNode := func(id string) *concurrency.Session {
		session, err := e.NewSession(ctx, 5)
		mustOK(t, err)
		// 新 session 后即登记清理，避免 Register 失败时留下续租。
		t.Cleanup(func() {
			session.Orphan()
			cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			_, _ = client.Revoke(cleanup, session.Lease())
		})
		mustOK(t, e.RegisterNode(ctx, session.Lease(), Node{ID: id}))
		return session
	}
	a, b := newNode("a"), newNode("b")
	if err := e.RegisterNode(ctx, b.Lease(), Node{ID: "a"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate node overwrote existing registration: %v", err)
	}

	leader, err := e.AcquireController(ctx, "a", a.Lease())
	mustOK(t, err)
	_, err = e.AcquireController(ctx, "b", b.Lease())
	requireConflict(t, err)
	_, err = e.ClaimShard(ctx, 0, "a", a.Lease())
	requireConflict(t, err) // 尚未分配。
	mustOK(t, e.SetAssignments(ctx, leader, Assignment{ShardID: 0, NodeID: "a"}, Assignment{ShardID: 1, NodeID: "a"}))
	owner, err := e.ClaimShard(ctx, 0, "a", a.Lease())
	mustOK(t, err)
	_, err = e.ClaimShard(ctx, 0, "a", b.Lease())
	requireConflict(t, err) // 不能冒用同名 Node 的另一条 lease。
	_, err = e.ClaimShard(ctx, 1, "b", b.Lease())
	requireConflict(t, err)

	before, err := e.State(ctx)
	mustOK(t, err)
	// 先写入再建立 Watch，验证从 snapshot+1 补回间隙事件。
	mustOK(t, e.SetAssignments(ctx, leader, Assignment{ShardID: 0, NodeID: "b"}))
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	watch := e.Watch(watchCtx, before.Revision+1)
	found := false
	for !found {
		select {
		case response, ok := <-watch:
			if !ok {
				t.Fatal("watch closed before event")
			}
			mustOK(t, response.Err())
			for _, event := range response.Events {
				if string(event.Kv.Key) == prefix+"/assignments/0" {
					if string(event.Kv.Value) != "b" || event.PrevKv == nil || string(event.PrevKv.Value) != "a" {
						t.Fatalf("unexpected watch event: %v", event)
					}
					found = true
				}
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	_, err = e.ClaimShard(ctx, 0, "b", b.Lease())
	requireConflict(t, err) // 改分配不能覆盖仍在退出的 owner。
	mustOK(t, e.ReleaseShard(ctx, 0, owner))
	next, err := e.ClaimShard(ctx, 0, "b", b.Lease())
	mustOK(t, err)
	if next.Epoch <= owner.Epoch {
		t.Fatal("ownership epoch did not advance")
	}
	requireConflict(t, e.ReleaseShard(ctx, 0, owner))
	mustOK(t, e.ReleaseController(ctx, leader))
	newLeader, err := e.AcquireController(ctx, "b", b.Lease())
	mustOK(t, err)
	requireConflict(t, e.ReleaseController(ctx, leader))
	requireConflict(t, e.SetAssignments(ctx, leader, Assignment{ShardID: 0}))

	// 任一目标 Node 不存在，整批分配都不能生效。
	requireConflict(t, e.SetAssignments(ctx, newLeader,
		Assignment{ShardID: 0}, Assignment{ShardID: 1, NodeID: "missing"}))
	state, err := e.State(ctx)
	mustOK(t, err)
	if state.Assignments[0] != "b" {
		t.Fatal("failed transaction partially changed assignments")
	}
	mustOK(t, e.SetAssignments(ctx, newLeader, Assignment{ShardID: 1}))
	mustOK(t, e.UnregisterNode(ctx, b.Lease()))
	select {
	case <-b.Done():
	case <-ctx.Done():
		t.Fatal("session did not report lease loss")
	}
	state, err = e.State(ctx)
	mustOK(t, err)
	if _, ok := state.Nodes["b"]; ok || state.Controller != nil || len(state.Owners) != 0 || state.Assignments[0] != "b" {
		t.Fatalf("lease revoke must delete live keys, but preserve assignment: %#v", state)
	}
	if _, ok := state.Assignments[1]; ok {
		t.Fatal("assignment was not removed")
	}
	_, err = e.ClaimShard(ctx, 0, "b", b.Lease())
	requireConflict(t, err)
}

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func requireConflict(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("want ErrConflict, got %v", err)
	}
}
