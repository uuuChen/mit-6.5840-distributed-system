package kvraft

import (
	"bytes"
	"log"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

type KVServer struct {
	me  int
	rsm *rsm.RSM

	// Your definitions here.
	mu   sync.Mutex
	memo map[string]*ValueElem
}

type ValueElem struct {
	Value   string
	Version rpc.Tversion
}

func (kv *KVServer) get(args rpc.GetArgs) rpc.GetReply {
	kv.mu.Lock()
	defer kv.mu.Unlock()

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
	kv.mu.Lock()
	defer kv.mu.Unlock()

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

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	// Your code here
	switch req := req.(type) {
	case rpc.GetArgs:
		args := req
		return kv.get(args)
	case rpc.PutArgs:
		args := req
		return kv.put(args)
	default:
		log.Fatalf("DoOp should execute only GetArgs and PutArgs %T", req)
		return nil
	}
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)

	kv.mu.Lock()
	e.Encode(kv.memo)
	kv.mu.Unlock()

	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var memo map[string]*ValueElem
	if err := d.Decode(&memo); err != nil {
		log.Fatalf("Failed to decode memo: %v", err)
	}

	kv.mu.Lock()
	kv.memo = memo
	kv.mu.Unlock()
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	*reply = rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
	err, rep := kv.rsm.Submit(*args)
	if err == rpc.ErrWrongLeader {
		reply.Err = err
		return
	}

	*reply = rep.(rpc.PutReply)
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{
		me:   me,
		memo: make(map[string]*ValueElem),
	}

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartKVServer(ends, Gid, srv, persister, tester.MaxRaftState)
}
