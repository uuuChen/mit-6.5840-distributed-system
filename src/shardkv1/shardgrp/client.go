package shardgrp

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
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

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{
		Key: key,
	}

	leader := ck.Leader()
	for {
		reply := rpc.GetReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.Get", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			leader = (leader + 1) % len(ck.servers)
			continue
		}

		ck.UpdateLeader(leader)

		if reply.Err == rpc.ErrNoKey || reply.Err == rpc.OK {
			return reply.Value, reply.Version, reply.Err
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{
		Key:     key,
		Value:   value,
		Version: version,
	}

	isFirst := true
	leader := ck.Leader()
	for {
		reply := rpc.PutReply{}

		ok := ck.Clnt.Call(ck.servers[leader], "KVServer.Put", &args, &reply)
		if !ok || reply.Err == rpc.ErrWrongLeader {
			isFirst = false
			leader = (leader + 1) % len(ck.servers)
			continue
		}

		ck.UpdateLeader(leader)

		if reply.Err == rpc.ErrVersion {
			if isFirst {
				return rpc.ErrVersion
			} else {
				return rpc.ErrMaybe
			}
		}

		return reply.Err
	}
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// Your code here
	return nil, ""
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// Your code here
	return ""
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// Your code here
	return ""
}
