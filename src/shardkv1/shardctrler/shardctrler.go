package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"log"
	"reflect"
	"strings"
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
	me string
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	sck.me = kvtest.RandValue(3)
	// Your code here.
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	nextCfg, _, err := sck.getConfig(keyConfigNext)
	if err == rpc.ErrNoKey {
		return
	}
	if err != rpc.OK {
		log.Fatalf("Failed to get next config: %v", err)
	}

	sck.ChangeConfigTo(nextCfg)
}

const (
	keyConfigCur  = "config/current"
	keyConfigNext = "config/next"
)

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	// Your code here

	sck.updateConfig(keyConfigNext, cfg, rpc.Tversion(0))
	sck.updateConfig(keyConfigCur, cfg, rpc.Tversion(0))
}

func (sck *ShardCtrler) isSameConfig(cfg1, cfg2 *shardcfg.ShardConfig) bool {
	same := reflect.DeepEqual(cfg1, cfg2)
	return same
}

func (sck *ShardCtrler) moveShard(
	shardID shardcfg.Tshid,
	from, to *shardcfg.ShardConfig,
) rpc.Err {
	fromClerk := sck.makeClerk(from, shardID)
	toClerk := sck.makeClerk(to, shardID)

	state, err := fromClerk.FreezeShard(shardID, to.Num)
	if err != rpc.OK {
		return err
	}

	err = toClerk.InstallShard(shardID, state, to.Num)
	if err != rpc.OK {
		return err
	}

	err = fromClerk.DeleteShard(shardID, to.Num)
	if err != rpc.OK {
		return err
	}

	return rpc.OK
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	// Your code here.
	sck.mu.Lock()
	defer sck.mu.Unlock()

	done := make([]bool, shardcfg.NShards)
	for {
		cur, curVer, err := sck.getConfig(keyConfigCur)
		if err != rpc.OK {
			log.Fatalf("Failed to get: %v", err)
		}

		if cur.Num >= new.Num {
			return
		}

		next, _, err := sck.getConfig(keyConfigNext)
		if err != rpc.OK {
			log.Fatalf("Failed to get: %v", err)
		}

		if !sck.isSameConfig(new, next) &&
			!sck.updateConfig(keyConfigNext, new, curVer) {
			return
		}

		wg := sync.WaitGroup{}
		errs := make([]rpc.Err, shardcfg.NShards)
		for i := range shardcfg.NShards {
			if cur.Shards[i] == new.Shards[i] || done[i] {
				continue
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = sck.moveShard(shardcfg.Tshid(i), cur, new)
				if errs[i] == rpc.OK {
					done[i] = true
				}

			}()
		}
		wg.Wait()

		hasAnyErr := false
		for _, err := range errs {
			if err != "" && err != rpc.OK {
				hasAnyErr = true
				break
			}
		}
		if hasAnyErr {
			continue
		}

		sck.updateConfig(keyConfigCur, new, curVer)
		return
	}
}

func (sck *ShardCtrler) makeClerk(cfg *shardcfg.ShardConfig, shardID shardcfg.Tshid) *shardgrp.Clerk {
	_, servers, ok := cfg.GidServers(shardID)
	if !ok {
		log.Fatalf("no servers for shard: %v", shardID)
	}

	return shardgrp.MakeClerk(sck.clnt, servers)
}

func (sck *ShardCtrler) updateConfig(key string, cfg *shardcfg.ShardConfig, ver rpc.Tversion) bool {
	id := kvtest.RandValue(8)
	val := id + "-" + cfg.String()
	for {
		err := sck.IKVClerk.Put(key, val, ver)
		if err == rpc.OK {
			return true
		}
		if err == rpc.ErrNoKey {
			return false
		}

		// rpc.ErrVersion || rpc.ErrMaybe

		_, getID, getVer, getErr := sck.getConfigWithID(key)
		if getErr == rpc.ErrNoKey {
			continue
		}

		if getVer > ver {
			return getID == id
		} else if getVer < ver {
			return false
		}

		// getVer == ver, we can retry
	}
}

func (sck *ShardCtrler) getConfigWithID(key string) (*shardcfg.ShardConfig, string, rpc.Tversion, rpc.Err) {
	val, ver, err := sck.IKVClerk.Get(key)
	if err != rpc.OK {
		return nil, "", rpc.Tversion(0), err
	}

	id, val, _ := strings.Cut(val, "-") // [id, configBytes]
	config := shardcfg.FromString(val)

	return config, id, ver, err

}

func (sck *ShardCtrler) getConfig(key string) (*shardcfg.ShardConfig, rpc.Tversion, rpc.Err) {
	config, _, ver, err := sck.getConfigWithID(key)
	return config, ver, err

}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	// Your code here.

	config, _, err := sck.getConfig(keyConfigCur)
	if err != rpc.OK {
		log.Fatalf("Failed to get: %v", err)
	}

	return config
}
