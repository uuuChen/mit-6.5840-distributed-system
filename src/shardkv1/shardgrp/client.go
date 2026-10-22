package shardgrp

import (
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

type Clerk struct {
	*tester.Clnt
	servers []string
	leader  int // last successful leader (index into servers[])
	// You can  add to this struct.
	mu sync.Mutex
	id string
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{Clnt: clnt, servers: servers}
	ck.UpdateLeader(0)
	ck.id = tester.Randstring(8)
	return ck
}

func (ck *Clerk) Leader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	return ck.leader
}

func (ck *Clerk) UpdateLeader(leader int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	ck.leader = leader
}

// rpc.OK || rpc.ErrNoKey || rpc.ErrWrongGroup
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{
		Key: key,
	}

	leader := ck.Leader()
	startServerIndex := leader
	for {
		reply := rpc.GetReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.Get", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			leader = (leader + 1) % len(ck.servers)
			if leader == startServerIndex {
				return "", rpc.Tversion(0), rpc.ErrWrongGroup
			}
			continue
		}

		ck.UpdateLeader(leader)
		return reply.Value, reply.Version, reply.Err
	}
}

func (ck *Clerk) PutWithStatus(key string, value string, version rpc.Tversion) (rpc.Err, bool) {
	args := rpc.PutArgs{
		Key:     key,
		Value:   value,
		Version: version,
	}

	mayHaveSucceeded := false
	leader := ck.Leader()
	startServerIndex := leader
	for {
		reply := rpc.PutReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.Put", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			mayHaveSucceeded = true
			leader = (leader + 1) % len(ck.servers)
			if leader == startServerIndex {
				return rpc.ErrWrongGroup, true
			}
			continue
		}

		ck.UpdateLeader(leader)

		switch reply.Err {
		case rpc.ErrVersion, rpc.ErrWrongGroup:
			return reply.Err, mayHaveSucceeded
		default:
			return reply.Err, false // rpc.OK || rpc.ErrNoKey
		}
	}
}

// rpc.OK || rpc.ErrNoKey || rpc.ErrVersion || rpc.ErrWrongGroup || rpc.ErrMaybe
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	err, mayHaveSucceeded := ck.PutWithStatus(key, value, version)
	if err == rpc.ErrVersion && mayHaveSucceeded {
		return rpc.ErrMaybe
	}
	return err
}

// rpc.OK || rpc.ErrWrongGroup
func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// Your code here
	args := shardrpc.FreezeShardArgs{
		Shard: s,
		Num:   num,
	}

	leader := ck.Leader()
	startServerIndex := leader
	for {
		reply := shardrpc.FreezeShardReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.FreezeShard", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			leader = (leader + 1) % len(ck.servers)
			if leader == startServerIndex {
				return []byte{}, rpc.ErrWrongGroup
			}
			continue
		}

		ck.UpdateLeader(leader)
		return reply.State, reply.Err
	}
}

// rpc.OK || rpc.ErrWrongGroup
func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.InstallShardArgs{
		Shard: s,
		State: state,
		Num:   num,
	}

	leader := ck.Leader()
	startServerIndex := leader
	for {
		reply := shardrpc.InstallShardReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.InstallShard", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			leader = (leader + 1) % len(ck.servers)
			if leader == startServerIndex {
				return rpc.ErrWrongGroup
			}
			continue
		}

		ck.UpdateLeader(leader)
		return reply.Err
	}
}

// rpc.OK || rpc.ErrWrongGroup
func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.DeleteShardArgs{
		Shard: s,
		Num:   num,
	}

	leader := ck.Leader()
	startServerIndex := leader
	for {
		reply := shardrpc.DeleteShardReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.DeleteShard", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			leader = (leader + 1) % len(ck.servers)
			if leader == startServerIndex {
				return rpc.ErrWrongGroup
			}
			continue
		}

		ck.UpdateLeader(leader)
		return reply.Err
	}
}
