package shardgrp

import (
	"bytes"
	"fmt"
	"log"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

const (
	ENVKEY = "65840ENV"

	DEBUG = false
)

type shardState string

const (
	shardStateNotServing shardState = "not_serving"
	shardStateServing    shardState = "serving"
	shardStateFrozen     shardState = "frozen"
)

type shardInfo struct {
	State shardState
	Num   shardcfg.Tnum
}

type KVServer struct {
	me  int
	rsm *rsm.RSM
	gid tester.Tgid

	// Your code here
	mu         sync.Mutex
	memo       map[string]*ValueElem       // key -> value
	shardsInfo [shardcfg.NShards]shardInfo // shardID -> shardInfo
}

type ValueElem struct {
	Value   string
	Version rpc.Tversion
}

// must be called with kv.mu held.
func (kv *KVServer) dPrintf(format string, v ...any) {
	if DEBUG {
		log.Printf("[gid %v][me %v][shardsInfo %+v] %v",
			kv.gid, kv.me, kv.shardsInfo, fmt.Sprintf(format, v...))
	}
}

// must be called with kv.mu held.
func (kv *KVServer) getShardState(key string) shardState {
	id := shardcfg.Key2Shard(key)
	info := kv.shardsInfo[id]
	return info.State
}

func (kv *KVServer) get(args rpc.GetArgs) rpc.GetReply {
	kv.dPrintf("get entry")

	kv.mu.Lock()
	defer func() {
		kv.dPrintf("kv.get release lock")
		kv.mu.Unlock()
	}()

	state := kv.getShardState(args.Key)
	kv.dPrintf("kv.get get lock, state: %v", state)
	if state != shardStateServing {
		return rpc.GetReply{Err: rpc.ErrWrongGroup}
	}

	elem, ok := kv.memo[args.Key]
	if !ok {
		return rpc.GetReply{Err: rpc.ErrNoKey}
	}

	return rpc.GetReply{
		Value:   elem.Value,
		Version: elem.Version,
		Err:     rpc.OK,
	}
}

func (kv *KVServer) put(args rpc.PutArgs) rpc.PutReply {
	// Your code here.
	kv.dPrintf("put entry")

	kv.mu.Lock()
	defer func() {
		kv.dPrintf("kv.put release lock")
		kv.mu.Unlock()
	}()

	state := kv.getShardState(args.Key)
	kv.dPrintf("kv.put get lock, state: %v", state)
	if state != shardStateServing {
		return rpc.PutReply{Err: rpc.ErrWrongGroup}
	}

	var newVersion rpc.Tversion
	elem, ok := kv.memo[args.Key]
	if !ok {
		if args.Version != 0 {
			return rpc.PutReply{Err: rpc.ErrNoKey}
		}
		newVersion = 1
	} else {
		if args.Version != elem.Version {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		newVersion = args.Version + 1
	}

	kv.memo[args.Key] = &ValueElem{
		Value:   args.Value,
		Version: newVersion,
	}
	return rpc.PutReply{Err: rpc.OK}
}

func (kv *KVServer) freezeShard(args shardrpc.FreezeShardArgs) (reply shardrpc.FreezeShardReply) {
	kv.dPrintf("kv.freezeShard entry")

	kv.mu.Lock()
	defer func() {
		kv.dPrintf("kv.freezeShard (%v) release lock", args.Shard)
		kv.mu.Unlock()
	}()

	kv.dPrintf("kv.freezeShard (%v) get lock", args.Shard)

	info := kv.shardsInfo[args.Shard]
	reply = shardrpc.FreezeShardReply{
		Num: info.Num,
		Err: rpc.ErrWrongGroup,
	}

	if info.Num > args.Num {
		return
	}

	switch info.State {
	case shardStateServing:
		if info.Num == args.Num {
			return
		}
	case shardStateFrozen:
		if info.Num < args.Num {
			return
		}
	case shardStateNotServing:
		if info.Num == args.Num {
			reply.Err = rpc.OK
			return
		}
	default:
		return
	}

	items := map[string]ValueElem{}
	for key, val := range kv.memo {
		id := shardcfg.Key2Shard(key)
		if args.Shard == id {
			items[key] = *val
		}
	}

	kv.shardsInfo[args.Shard] = shardInfo{
		State: shardStateFrozen,
		Num:   args.Num,
	}

	reply = shardrpc.FreezeShardReply{
		State: encode(items),
		Num:   args.Num,
		Err:   rpc.OK,
	}

	return
}

func (kv *KVServer) installShard(args shardrpc.InstallShardArgs) (reply shardrpc.InstallShardReply) {
	kv.dPrintf("kv.installShard entry")

	kv.mu.Lock()
	defer func() {
		kv.dPrintf("kv.installShard (%v) release lock", args.Shard)
		kv.mu.Unlock()
	}()

	kv.dPrintf("kv.installShard (%v) get lock", args.Shard)

	reply.Err = rpc.ErrWrongGroup

	info := kv.shardsInfo[args.Shard]
	if info.Num > args.Num {
		return
	}

	switch info.State {
	case shardStateServing:
		if info.Num == args.Num {
			reply.Err = rpc.OK
			return
		}
		return
	case shardStateNotServing:
		if info.Num == args.Num {
			return
		}
	default:
		return
	}

	items := map[string]ValueElem{}
	decode(args.State, &items)

	for key, val := range items {
		kv.memo[key] = &val
	}

	kv.shardsInfo[args.Shard] = shardInfo{
		State: shardStateServing,
		Num:   args.Num,
	}

	reply = shardrpc.InstallShardReply{Err: rpc.OK}

	return
}

func (kv *KVServer) deleteShard(args shardrpc.DeleteShardArgs) (reply shardrpc.DeleteShardReply) {
	kv.dPrintf("kv.deleteShard entry")

	kv.mu.Lock()
	defer func() {
		kv.dPrintf("kv.deleteShard (%v) release lock", args.Shard)
		kv.mu.Unlock()
	}()

	kv.dPrintf("kv.deleteShard (%v) get lock", args.Shard)

	reply.Err = rpc.ErrWrongGroup

	info := kv.shardsInfo[args.Shard]
	if info.Num > args.Num {
		return
	}

	switch info.State {
	case shardStateNotServing:
		if info.Num == args.Num {
			reply.Err = rpc.OK
			return
		}
		return
	case shardStateFrozen:
	default:
		return
	}

	for key := range kv.memo {
		id := shardcfg.Key2Shard(key)
		if args.Shard == id {
			delete(kv.memo, key)
		}
	}

	kv.shardsInfo[args.Shard] = shardInfo{
		State: shardStateNotServing,
		Num:   args.Num,
	}

	reply = shardrpc.DeleteShardReply{Err: rpc.OK}

	return
}

func (kv *KVServer) DoOp(req any) any {
	// Your code here
	switch req := req.(type) {
	case rpc.GetArgs:
		return kv.get(req)
	case rpc.PutArgs:
		return kv.put(req)
	case shardrpc.FreezeShardArgs:
		return kv.freezeShard(req)
	case shardrpc.InstallShardArgs:
		return kv.installShard(req)
	case shardrpc.DeleteShardArgs:
		return kv.deleteShard(req)
	default:
		log.Fatalf("DoOp should execute only GetArgs and PutArgs %T", req)
		return nil
	}
}

func encode(items ...interface{}) []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	for _, item := range items {
		err := e.Encode(item)
		if err != nil {
			log.Fatalf("Failed to encode item: %v", item)
		}
	}
	return w.Bytes()
}

func decode(data []byte, ptrs ...interface{}) {
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	for _, ptr := range ptrs {
		if err := d.Decode(ptr); err != nil {
			log.Fatalf("Failed to decode memo: %v", err)
		}
	}
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()

	return encode(kv.memo, kv.shardsInfo)
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	var memo map[string]*ValueElem
	var shardsInfo [shardcfg.NShards]shardInfo
	decode(data, &memo, &shardsInfo)

	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.memo = memo
	kv.shardsInfo = shardsInfo
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here
	kv.dPrintf("Get entry")

	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	kv.dPrintf("Get reply")
	*reply = rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here
	kv.dPrintf("Put entry")

	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	kv.dPrintf("Put reply")
	*reply = rep.(rpc.PutReply)
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	// Your code here
	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	*reply = rep.(shardrpc.FreezeShardReply)
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	// Your code here
	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	*reply = rep.(shardrpc.InstallShardReply)
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	// Your code here
	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	*reply = rep.(shardrpc.DeleteShardReply)
}

// only for gid1
func (kv *KVServer) setAllShardsState(state shardState) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for i := range kv.shardsInfo {
		kv.shardsInfo[i].State = state
	}
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	kv := &KVServer{
		gid:        gid,
		me:         me,
		memo:       make(map[string]*ValueElem),
		shardsInfo: [shardcfg.NShards]shardInfo{},
	}
	// Your code here
	if gid == shardcfg.Gid1 {
		kv.setAllShardsState(shardStateServing)
	} else {
		kv.setAllShardsState(shardStateNotServing)
	}

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
