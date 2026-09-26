package lock

import (
	"fmt"
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	key           string
	Mu            sync.Mutex
	uuid          string
	lockedVersion rpc.Tversion
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{
		ck:   ck,
		key:  fmt.Sprintf("lock/%v", lockname),
		uuid: kvtest.RandValue(8),
	}
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	lk.Mu.Lock()
	defer lk.Mu.Unlock()

	for {
		value, version, _ := lk.ck.Get(lk.key)
		if value != "" {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// Can TryAcquire
		putErr := lk.ck.Put(lk.key, lk.uuid, version)
		switch putErr {
		case rpc.OK: // Acquired
			lk.lockedVersion = version + 1
			return

		case rpc.ErrMaybe:
			value, _, _ := lk.ck.Get(lk.key)
			if value == lk.uuid { // Acquired
				lk.lockedVersion = version + 1
				return
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	// Your code here
	lk.Mu.Lock()
	defer lk.Mu.Unlock()

	for {
		putErr := lk.ck.Put(lk.key, "", lk.lockedVersion)

		if putErr == rpc.OK {
			return
		}

		_, version, _ := lk.ck.Get(lk.key)
		if version > lk.lockedVersion {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}
}
