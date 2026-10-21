package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client uses the shardctrler to query for the current
// configuration and find the assignment of shards (keys) to groups,
// and then talks to the group that holds the key's shard.
//

import (
	"log"
	"sync"

	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardctrler"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler
	rcks map[tester.Tgid]*shardgrp.Clerk
	// You will have to modify this struct.
	mu sync.Mutex
}

// The tester calls MakeClerk and passes in a shardctrler so that
// client can call it's Query method
func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt: clnt,
		sck:  sck,
	}
	ck.rcks = make(map[tester.Tgid]*shardgrp.Clerk)
	// You'll have to add code here.
	return ck
}

func (ck *Clerk) GetClerk(gid tester.Tgid) (*shardgrp.Clerk, bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	rck, ok := ck.rcks[gid]
	return rck, ok
}

func (ck *Clerk) updateClerks(gid tester.Tgid, clerk *shardgrp.Clerk) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	ck.rcks[gid] = clerk
}

// Get a key from a shardgrp.  You can use shardcfg.Key2Shard(key) to
// find the shard responsible for the key and ck.sck.Query() to read
// the current configuration and lookup the servers in the group
// responsible for key.  You can make a clerk for that group by
// calling shardgrp.MakeClerk(ck.clnt, servers).
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.

	shardID := shardcfg.Key2Shard(key)

	for {
		config := ck.sck.Query()
		gid, servers, ok := config.GidServers(shardID)
		if !ok {
			log.Fatalf("no servers for shard: %v", shardID)
		}

		clerk := shardgrp.MakeClerk(ck.clnt, servers)
		ck.updateClerks(gid, clerk)

		val, version, err := clerk.Get(key)
		if err == rpc.ErrWrongGroup {
			continue
		}

		return val, version, err // rpc.OK || rpc.ErrNoKey
	}
}

// Put a key to a shard group.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	shardID := shardcfg.Key2Shard(key)

	mayHaveSucceeded := false
	for {
		config := ck.sck.Query()
		gid, servers, ok := config.GidServers(shardID)
		if !ok {
			log.Fatalf("no servers for shard: %v", shardID)
		}

		clerk := shardgrp.MakeClerk(ck.clnt, servers)
		ck.updateClerks(gid, clerk)

		err, uncertain := clerk.PutWithStatus(key, value, version)
		mayHaveSucceeded = mayHaveSucceeded || uncertain

		if err == rpc.ErrWrongGroup {
			continue
		}

		if err == rpc.ErrVersion && mayHaveSucceeded {
			return rpc.ErrMaybe
		}

		return err // rpc.OK || rpc.ErrNoKey || rpc.ErrVersion
	}
}
