// Copyright (c) 2026 Innnsane. All rights reserved.
// Author: Innnsane
// Co-Author: OpenAI Codex

package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// Etcd 没有本地可变状态、额外锁或自建 goroutine。
// client 的连接配置和 Close 由调用方负责，避免再封装一套 SDK 配置。
type Etcd struct {
	client *clientv3.Client
	prefix string
}

var _ IEtcd = (*Etcd)(nil)

// New 不执行 I/O。prefix 必须是非根绝对路径，例如 /goactor/demo。
// 此命名空间由本包独占；不要绕过本包修改其中的 key。
func New(client *clientv3.Client, prefix string) (*Etcd, error) {
	if client == nil || !strings.HasPrefix(prefix, "/") || strings.TrimSpace(prefix) != prefix ||
		!utf8.ValidString(prefix) || strings.ContainsRune(prefix, '\x00') {
		return nil, fmt.Errorf("%w: client and absolute prefix required", ErrInvalid)
	}
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" || prefix == "/" || path.Clean(prefix) != prefix {
		return nil, fmt.Errorf("%w: non-root clean prefix required", ErrInvalid)
	}
	return &Etcd{client: client, prefix: prefix + "/"}, nil
}

func (e *Etcd) NewSession(ctx context.Context, ttl int) (*concurrency.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("%w: positive session TTL required", ErrInvalid)
	}
	return concurrency.NewSession(e.client, concurrency.WithContext(ctx), concurrency.WithTTL(ttl))
}

func (e *Etcd) RegisterNode(ctx context.Context, lease clientv3.LeaseID, node Node) error {
	if err := validateIdentity(node.ID, lease); err != nil {
		return err
	}
	value, err := json.Marshal(node)
	if err != nil {
		return err
	}
	key := e.nodeKey(node.ID)
	_, err = e.commit(ctx,
		[]clientv3.Cmp{clientv3.Compare(clientv3.Version(key), "=", 0)},
		clientv3.OpPut(key, string(value), clientv3.WithLease(lease)))
	return err
}

func (e *Etcd) UnregisterNode(ctx context.Context, lease clientv3.LeaseID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lease == clientv3.NoLease {
		return fmt.Errorf("%w: lease required", ErrInvalid)
	}
	_, err := e.client.Revoke(ctx, lease)
	return err
}

func (e *Etcd) AcquireController(ctx context.Context, nodeID string, lease clientv3.LeaseID) (Ownership, error) {
	return e.claim(ctx, e.prefix+"controller", nodeID, lease, nil)
}

func (e *Etcd) ReleaseController(ctx context.Context, owner Ownership) error {
	return e.release(ctx, e.prefix+"controller", owner)
}

func (e *Etcd) SetAssignments(ctx context.Context, controller Ownership, assignments ...Assignment) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateOwner(controller); err != nil {
		return err
	}
	checks := ownerChecks(e.prefix+"controller", controller)
	ops := make([]clientv3.Op, 0, len(assignments))
	seen := make(map[int32]bool, len(assignments))
	for _, a := range assignments {
		if a.ShardID < 0 || seen[a.ShardID] {
			return fmt.Errorf("%w: negative or duplicate shard %d", ErrInvalid, a.ShardID)
		}
		seen[a.ShardID] = true
		key := e.shardKey("assignments", a.ShardID)
		if a.NodeID == "" {
			ops = append(ops, clientv3.OpDelete(key))
		} else {
			if !validNodeID(a.NodeID) {
				return fmt.Errorf("%w: invalid node id", ErrInvalid)
			}
			checks = append(checks, clientv3.Compare(clientv3.Version(e.nodeKey(a.NodeID)), ">", 0))
			// 分配不挂 lease：Controller 切换不撤销已有计划，Node 故障由新计划修正。
			ops = append(ops, clientv3.OpPut(key, a.NodeID))
		}
	}
	if len(ops) == 0 {
		return nil
	}
	_, err := e.commit(ctx, checks, ops...)
	return err
}

func (e *Etcd) ClaimShard(ctx context.Context, shardID int32, nodeID string, lease clientv3.LeaseID) (Ownership, error) {
	if shardID < 0 {
		return Ownership{}, fmt.Errorf("%w: negative shard", ErrInvalid)
	}
	return e.claim(ctx, e.shardKey("owners", shardID), nodeID, lease,
		[]clientv3.Cmp{clientv3.Compare(clientv3.Value(e.shardKey("assignments", shardID)), "=", nodeID)})
}

func (e *Etcd) ReleaseShard(ctx context.Context, shardID int32, owner Ownership) error {
	if shardID < 0 {
		return fmt.Errorf("%w: negative shard", ErrInvalid)
	}
	return e.release(ctx, e.shardKey("owners", shardID), owner)
}

func (e *Etcd) State(ctx context.Context) (State, error) {
	if err := ctx.Err(); err != nil {
		return State{}, err
	}
	result, err := e.client.Get(ctx, e.prefix, clientv3.WithPrefix())
	if err != nil {
		return State{}, err
	}
	return e.decodeState(result)
}

func (e *Etcd) Watch(ctx context.Context, revision int64) clientv3.WatchChan {
	return e.client.Watch(ctx, e.prefix, clientv3.WithPrefix(),
		clientv3.WithRev(revision), clientv3.WithPrevKV())
}

func (e *Etcd) claim(ctx context.Context, key, nodeID string, lease clientv3.LeaseID, checks []clientv3.Cmp) (Ownership, error) {
	if err := validateIdentity(nodeID, lease); err != nil {
		return Ownership{}, err
	}
	checks = append(checks,
		clientv3.Compare(clientv3.LeaseValue(e.nodeKey(nodeID)), "=", lease),
		clientv3.Compare(clientv3.Version(key), "=", 0))
	revision, err := e.commit(ctx, checks, clientv3.OpPut(key, nodeID, clientv3.WithLease(lease)))
	if err != nil {
		return Ownership{}, err
	}
	return Ownership{NodeID: nodeID, LeaseID: lease, Epoch: revision}, nil
}

func (e *Etcd) release(ctx context.Context, key string, owner Ownership) error {
	if err := validateOwner(owner); err != nil {
		return err
	}
	_, err := e.commit(ctx, ownerChecks(key, owner), clientv3.OpDelete(key))
	return err
}

func (e *Etcd) commit(ctx context.Context, checks []clientv3.Cmp, ops ...clientv3.Op) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	result, err := e.client.Txn(ctx).If(checks...).Then(ops...).Commit()
	if err != nil {
		return 0, err
	}
	if !result.Succeeded {
		return 0, ErrConflict
	}
	return result.Header.GetRevision(), nil
}

func ownerChecks(key string, owner Ownership) []clientv3.Cmp {
	return []clientv3.Cmp{
		clientv3.Compare(clientv3.CreateRevision(key), "=", owner.Epoch),
		clientv3.Compare(clientv3.LeaseValue(key), "=", owner.LeaseID),
		clientv3.Compare(clientv3.Value(key), "=", owner.NodeID),
	}
}

func (e *Etcd) nodeKey(id string) string { return e.prefix + "nodes/" + id }

func (e *Etcd) shardKey(kind string, id int32) string {
	return e.prefix + kind + "/" + strconv.FormatInt(int64(id), 10)
}

func validNodeID(id string) bool {
	return id != "" && id != "." && id != ".." && strings.TrimSpace(id) == id &&
		utf8.ValidString(id) && !strings.ContainsAny(id, "/\x00")
}

func validateIdentity(nodeID string, lease clientv3.LeaseID) error {
	if !validNodeID(nodeID) || lease == clientv3.NoLease {
		return fmt.Errorf("%w: node id and lease required", ErrInvalid)
	}
	return nil
}

func validateOwner(owner Ownership) error {
	if err := validateIdentity(owner.NodeID, owner.LeaseID); err != nil {
		return err
	}
	if owner.Epoch <= 0 {
		return fmt.Errorf("%w: positive ownership epoch required", ErrInvalid)
	}
	return nil
}

func (e *Etcd) decodeState(result *clientv3.GetResponse) (State, error) {
	state := State{
		Revision: result.Header.GetRevision(), Nodes: make(map[string]Node),
		Assignments: make(map[int32]string), Owners: make(map[int32]Ownership),
	}
	for _, kv := range result.Kvs {
		key := strings.TrimPrefix(string(kv.Key), e.prefix)
		var err error
		switch {
		case strings.HasPrefix(key, "nodes/"):
			var node Node
			err = json.Unmarshal(kv.Value, &node)
			if err == nil && (!validNodeID(node.ID) || node.ID != strings.TrimPrefix(key, "nodes/") || kv.Lease == 0) {
				err = ErrInvalid
			}
			node.LeaseID = clientv3.LeaseID(kv.Lease)
			state.Nodes[node.ID] = node
		case key == "controller":
			owner := decodeOwner(kv)
			err = validateOwner(owner)
			state.Controller = &owner
		case strings.HasPrefix(key, "assignments/"), strings.HasPrefix(key, "owners/"):
			kind, id, _ := strings.Cut(key, "/")
			var shard int64
			shard, err = strconv.ParseInt(id, 10, 32)
			if err == nil && (shard < 0 || strconv.FormatInt(shard, 10) != id) {
				err = ErrInvalid
			}
			if err == nil {
				if kind == "assignments" {
					if !validNodeID(string(kv.Value)) {
						err = ErrInvalid
					}
					state.Assignments[int32(shard)] = string(kv.Value)
				} else {
					owner := decodeOwner(kv)
					err = validateOwner(owner)
					state.Owners[int32(shard)] = owner
				}
			}
		default:
			err = ErrInvalid
		}
		if err != nil {
			return State{}, fmt.Errorf("etcd: decode %q: %w", kv.Key, err)
		}
	}
	return state, nil
}

func decodeOwner(kv *mvccpb.KeyValue) Ownership {
	return Ownership{
		NodeID: string(kv.Value), LeaseID: clientv3.LeaseID(kv.Lease), Epoch: kv.CreateRevision,
	}
}
