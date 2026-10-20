package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"log"
	"sync"

	kvsrv "6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here.
	mu sync.Mutex
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
}

const (
	keyConfig = "config"
)

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	// Your code here

	err := sck.IKVClerk.Put(keyConfig, cfg.String(), rpc.Tversion(0))
	if err != rpc.OK {
		log.Fatalf("Failed to put in initConfig: %v", err)
	}
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	// Your code here.
	sck.mu.Lock()
	defer sck.mu.Unlock()

	oldVal, oldVer, err := sck.IKVClerk.Get(keyConfig)
	if err != rpc.OK {
		log.Fatalf("Failed to get: %v", err)
	}

	old := shardcfg.FromString(oldVal)
	if old.Num >= new.Num {
		return
	}

	wg := sync.WaitGroup{}
	for i := 0; i < shardcfg.NShards; i++ {
		if old.Shards[i] == new.Shards[i] {
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()

			shardID := shardcfg.Tshid(i)

			oldClerk := sck.makeClerk(old, shardID)
			newClerk := sck.makeClerk(new, shardID)

			state, err := oldClerk.FreezeShard(shardID, new.Num)
			if err != rpc.OK {
				return
			}

			err = newClerk.InstallShard(shardID, state, new.Num)
			if err != rpc.OK {
				return
			}

			err = oldClerk.DeleteShard(shardID, new.Num)
			if err != rpc.OK {
				return
			}
		}()
	}
	wg.Wait()

	sck.updateConfig(new, oldVer)
}

func (sck *ShardCtrler) makeClerk(cfg *shardcfg.ShardConfig, shardID shardcfg.Tshid) *shardgrp.Clerk {
	_, servers, ok := cfg.GidServers(shardID)
	if !ok {
		log.Fatalf("no servers for shard: %v", shardID)
	}

	return shardgrp.MakeClerk(sck.clnt, servers)
}

func (sck *ShardCtrler) updateConfig(cfg *shardcfg.ShardConfig, ver rpc.Tversion) {
	for {
		err := sck.IKVClerk.Put(keyConfig, cfg.String(), ver)
		if err != rpc.ErrMaybe {
			return
		}

		_, getVer, _ := sck.IKVClerk.Get(keyConfig)
		if getVer >= ver {
			return
		}
	}
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	// Your code here.

	val, _, err := sck.IKVClerk.Get(keyConfig)
	if err != rpc.OK {
		log.Fatalf("Failed to get: %v", err)
	}

	return shardcfg.FromString(val)
}
