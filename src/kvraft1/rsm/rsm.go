package rsm

import (
	"bytes"
	"fmt"
	"log"
	"sync"
	"time"

	"math/rand"

	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Me  int
	ID  string
	Req any
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	debug        bool
	submitCh     map[string]chan any
	// Your definitions here.
	lastApplied int
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		debug:        true,
		submitCh:     make(map[string]chan any),
		lastApplied:  0,
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}

	snapshotBytes := persister.ReadSnapshot()
	if len(snapshotBytes) > 0 {
		rsm.restoreSnapshot(snapshotBytes)
	}

	go rsm.handleApplyMessages()

	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

func (rsm *RSM) brief() string {
	return fmt.Sprintf("[me %v]", rsm.me)
}

func (rsm *RSM) dPrintf(format string, a ...interface{}) {
	if rsm.debug {
		log.Printf(rsm.brief()+" "+format, a...)
	}
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.

	// your code here
	id := randValue(8)
	command := Op{
		Me:  rsm.me,
		ID:  id,
		Req: req,
	}

	ch := make(chan any, 1)
	rsm.mu.Lock()
	rsm.submitCh[id] = ch
	rsm.mu.Unlock()
	defer func() {
		rsm.mu.Lock()
		delete(rsm.submitCh, id)
		rsm.mu.Unlock()
	}()

	_, startTerm, isLeader := rsm.rf.Start(command)
	if !isLeader {
		return rpc.ErrWrongLeader, nil // i'm dead, try another server.
	}

	ticker := time.NewTicker(1 * time.Millisecond)
	defer ticker.Stop()

	var result any
	for {
		select {
		case result = <-ch:
			return rpc.OK, result
		case <-ticker.C:
			curTerm, isLeader := rsm.rf.GetState()
			if startTerm < curTerm || !isLeader {
				return rpc.ErrWrongLeader, nil
			}
		}
	}
}

type SnapshotData struct {
	LastApplied int
	State       []byte
}

func (data *SnapshotData) Encode() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if err := e.Encode(data); err != nil {
		log.Fatalf("Failed to encode snapshot data: %v", err)
	}
	return w.Bytes()
}

func (data *SnapshotData) Decode(b []byte) {
	r := bytes.NewBuffer(b)
	d := labgob.NewDecoder(r)
	if err := d.Decode(data); err != nil {
		log.Fatalf("Failed to decode snapshot data: %v", err)
	}
}

// must be called in synchronous
func (rsm *RSM) restoreSnapshot(b []byte) {
	data := SnapshotData{}
	data.Decode(b)

	rsm.sm.Restore(data.State)
	rsm.lastApplied = data.LastApplied
}

// must be called in synchronous
func (rsm *RSM) maybeDoSnapshot() {
	if rsm.maxraftstate == -1 {
		return
	}

	rfBytes := rsm.rf.PersistBytes()
	if rfBytes <= rsm.maxraftstate {
		return
	}

	data := SnapshotData{
		LastApplied: rsm.lastApplied,
		State:       rsm.sm.Snapshot(),
	}
	rsm.rf.Snapshot(rsm.lastApplied, data.Encode())
}

// must be called in synchronous
func (rsm *RSM) handleApplyCommand(msg raftapi.ApplyMsg) {
	op := msg.Command.(Op)
	result := rsm.sm.DoOp(op.Req)
	rsm.lastApplied = msg.CommandIndex

	rsm.maybeDoSnapshot()

	rsm.mu.Lock()
	ch, ok := rsm.submitCh[op.ID]
	if !ok {
		rsm.mu.Unlock()
		return
	}
	rsm.mu.Unlock()

	go func() {
		ch <- result
	}()
}

// must be called in synchronous
func (rsm *RSM) handleApplySnapshot(msg raftapi.ApplyMsg) {
	if rsm.lastApplied >= msg.SnapshotIndex {
		return
	}

	rsm.restoreSnapshot(msg.Snapshot)
}

func (rsm *RSM) handleApplyMessages() {
	for msg := range rsm.applyCh {
		if msg.CommandValid {
			rsm.handleApplyCommand(msg)
		} else if msg.SnapshotValid {
			rsm.handleApplySnapshot(msg)
		} else {
			log.Fatalf("invalid apply message: %+v", msg)
		}
	}
}

func randValue(n int) string {
	const letterBytes = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

	b := make([]byte, n)
	for i := range b {
		b[i] = letterBytes[rand.Int63()%int64(len(letterBytes))]
	}
	return string(b)
}
