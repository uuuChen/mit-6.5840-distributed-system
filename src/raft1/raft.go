package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"bytes"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type Role string

const (
	RoleLeader    Role = "leader"
	RoleCandidate Role = "candidate"
	RoleFollower  Role = "follower"
)

type LogEntry struct {
	Term    int
	Command interface{}
}

type Logs struct {
	Entries           []LogEntry
	LastIncludedTerm  int
	LastIncludedIndex int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what

	// Persistent state on all servers
	currentTerm int
	votedFor    int
	logs        Logs

	// volatile state on all servers
	role            Role
	commitIndex     int
	lastApplied     int
	electionTimeout time.Time
	applyCh         chan raftapi.ApplyMsg
	snapshot        []byte
	pendingSnapshot []byte // pending to be applied

	// volatile state on leader
	nextIndex     []int
	matchIndex    []int
	replicateSigs []chan bool
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// Your code here (3A).

	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.role == RoleLeader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).

// must be called with rf.mu held.
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)

	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.logs)

	raftstate := w.Bytes()
	rf.persister.Save(raftstate, rf.snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data, snapshot []byte) {
	// Your code here (3C).
	// Example:

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if len(data) < 1 { // bootstrap without any state?
		return
	}

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var logs Logs

	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&logs) != nil {
		log.Fatal("Failed to decode")
		return
	}

	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.logs = logs
	rf.lastApplied = rf.logs.LastIncludedIndex
	rf.snapshot = snapshot
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.logs.LastIncludedIndex { // stale snapshot
		return
	}

	rf.dPrintf("receive snapshot (snapshotIndex %v, commitIndex %v, log brief %v)",
		index, rf.commitIndex, rf.logs.Brief())

	rf.logs.compact(index)

	rf.dPrintf("after snapshot (snapshotIndex %v, commitIndex %v, log brief %v, logs %v)",
		index, rf.commitIndex, rf.logs.Brief(), rf.logs.all())
	rf.snapshot = snapshot
	rf.persist()
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

func (rf *Raft) Brief() string {
	return fmt.Sprintf("[Term %v][Me %v][VoteFor %v][Role %v]%v", rf.currentTerm, rf.me, rf.votedFor, rf.role, rf.logs.Brief())
}

func (rf *Raft) dPrintf(format string, a ...interface{}) {
	if Debug {
		DPrintf(rf.Brief()+" "+format, a...)
	}
}

func (rf *Raft) Fatalf(format string, a ...interface{}) {
	log.Fatalf(rf.Brief()+" "+format, a...)
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	rf.dPrintf("request vote: %+v", *args)

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}
	if rf.votedFor != -1 && rf.votedFor != args.CandidateID {
		return
	}

	lastLog, lastLogIndex := rf.logs.last()
	if !(lastLog.Term < args.LastLogTerm ||
		(lastLog.Term == args.LastLogTerm && lastLogIndex <= args.LastLogIndex)) {
		return
	}

	rf.dPrintf("vote: %v", args.CandidateID)

	rf.votedFor = args.CandidateID
	reply.VoteGranted = true
	rf.resetElectionTimeout()

	rf.persist()
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type AppendEntriesArg struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int
	XIndex  int
	XLen    int
}

type InstallSnapshotArg struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArg, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	snapIndex := args.LastIncludedIndex
	snapTerm := args.LastIncludedTerm

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	} else if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		reply.Term = args.Term
	}

	if snapIndex <= rf.logs.LastIncludedIndex { // stale snapshot
		return
	}

	rf.snapshot = args.Data
	rf.pendingSnapshot = args.Data
	rf.maybeUpdateCommitIndex(snapIndex, snapIndex)

	if rf.logs.isValid(snapIndex) {
		log := rf.logs.entry(snapIndex)
		if log.Term == snapTerm {
			rf.dPrintf("compact snapshot (snapIndex %v)", snapIndex)
			rf.logs.compact(snapIndex)
			rf.persist()
			return
		}
	}

	rf.dPrintf("discard all, (snapTerm %v, snapIndex %v, commitIndex %v, lastIndex %v)",
		snapTerm, snapIndex, rf.commitIndex, rf.logs.lastIndex())
	rf.logs.discardAll(snapIndex, snapTerm)
	rf.persist()
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArg, reply *InstallSnapshotReply) bool {
	ok := rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
	return ok
}

// must be called with rf.mu held.
func (rf *Raft) getTermFirstIndex(term int) int {
	logs := rf.logs.all()
	for i := 0; i < len(logs); i++ {
		if logs[i].Term == term {
			return rf.logs.index(i)
		}
	}
	return -1
}

// must be called with rf.mu held.
func (rf *Raft) getTermLastIndex(term int) int {
	logs := rf.logs.all()
	for i := len(logs) - 1; i >= 0; i-- {
		if logs[i].Term == term {
			return rf.logs.index(i)
		}
	}
	return -1
}

// must be called with rf.mu held.
func (l *Logs) Brief() string {
	return fmt.Sprintf("[LastIncludedIndex %v][LastIncludedTerm %v][LastIndex %v]", l.LastIncludedIndex, l.LastIncludedTerm, l.lastIndex())
}

// must be called with rf.mu held.
func (l *Logs) isValid(index int) bool {
	return l.firstIndex() <= index && index <= l.lastIndex()
}

// must be called with rf.mu held.
func (l *Logs) append(entries []LogEntry) {
	l.Entries = append(l.Entries, entries...)
}

// must be called with rf.mu held.
// index must be in [lastIncludedIndex, lastLogIndex].
func (l *Logs) entry(index int) LogEntry {
	sliceIndex := index - l.LastIncludedIndex
	return l.Entries[sliceIndex]
}

// must be called with rf.mu held.
// startIndex must be in [lastIncludedIndex, lastLogIndex+1].
func (l *Logs) startFrom(startIndex int) []LogEntry {
	sliceIndex := startIndex - l.LastIncludedIndex
	return l.Entries[sliceIndex:]
}

// must be called with rf.mu held.
func (l *Logs) all() []LogEntry {
	return l.Entries
}

// must be called with rf.mu held.
func (l *Logs) index(sliceIndex int) int {
	return l.LastIncludedIndex + sliceIndex
}

// must be called with rf.mu held.
func (l *Logs) firstIndex() int {
	return l.LastIncludedIndex
}

// must be called with rf.mu held.
func (l *Logs) lastIndex() int {
	return l.LastIncludedIndex + len(l.Entries) - 1
}

// must be called with rf.mu held.
func (l *Logs) first() (LogEntry, int) {
	index := l.firstIndex()
	return l.entry(index), index
}

// must be called with rf.mu held.
func (l *Logs) last() (LogEntry, int) {
	index := l.lastIndex()
	return l.entry(index), index
}

// must be called with rf.mu held.
func (l *Logs) discardAll(snapshotIndex, snapshotTerm int) {
	l.Entries = []LogEntry{
		{Term: snapshotTerm},
	}

	l.LastIncludedIndex = snapshotIndex
	l.LastIncludedTerm = snapshotTerm
}

// must be called with rf.mu held.
func (l *Logs) compact(snapshotIndex int) {
	l.truncateFromHead(snapshotIndex)
	l.LastIncludedIndex = snapshotIndex

	firstLog, _ := l.first()
	l.LastIncludedTerm = firstLog.Term
}

// must be called with rf.mu held.
func (l *Logs) truncateFromHead(excludedIndex int) {
	sliceIndex := excludedIndex - l.LastIncludedIndex
	l.Entries = l.Entries[sliceIndex:]
}

// must be called with rf.mu held.
func (l *Logs) truncateFromTail(includedIndex int) {
	sliceIndex := includedIndex - l.LastIncludedIndex
	l.Entries = l.Entries[:sliceIndex]
}

func (rf *Raft) AppendEntries(args *AppendEntriesArg, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	rf.dPrintf("receive AppendEntries RPC: %+v", *args)

	replySuccess := func() AppendEntriesReply {
		return AppendEntriesReply{
			Term:    rf.currentTerm,
			Success: true,
		}
	}
	replyFailure := func(xTerm, xIndex, xLen int) AppendEntriesReply {
		return AppendEntriesReply{
			Term:    rf.currentTerm,
			Success: false,
			XTerm:   xTerm,
			XIndex:  xIndex,
			XLen:    xLen,
		}
	}

	if args.Term < rf.currentTerm {
		*reply = replyFailure(-1, -1, -1)
		return
	}

	rf.becomeFollower(args.Term)
	rf.resetElectionTimeout()

	// rf.currentTerm must equal to args.Term now

	firstIndex := rf.logs.firstIndex()
	lastIndex := rf.logs.lastIndex()

	if args.PrevLogIndex < firstIndex {
	} else if args.PrevLogIndex > lastIndex {
		*reply = replyFailure(-1, -1, lastIndex+1)
		return
	} else { // [firstIndex, lastIndex]
		term := rf.logs.entry(args.PrevLogIndex).Term
		if term != args.PrevLogTerm {
			*reply = replyFailure(term, rf.getTermFirstIndex(term), -1)
			return
		}
	}

	// sync logs
	for k, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + k

		if index <= firstIndex { // index is in snapshot, so we can skip those indices in snapshot
			continue
		}
		if index > lastIndex {
			rf.appendLogEntry(args.Entries[k:])
			break
		}

		if rf.logs.entry(index).Term != entry.Term {
			rf.logs.truncateFromTail(index)
			rf.appendLogEntry(args.Entries[k:])
			break
		}
	}

	// update commit index
	lastMatchedIndex := args.PrevLogIndex + len(args.Entries)
	rf.maybeUpdateCommitIndex(args.LeaderCommit, lastMatchedIndex)

	*reply = replySuccess()
}

// must be called with rf.mu held.
func (rf *Raft) maybeUpdateCommitIndex(leaderCommitIndex int, lastSameIndex int) {
	if rf.commitIndex >= leaderCommitIndex {
		return
	}

	rf.commitIndex = max(rf.commitIndex, min(leaderCommitIndex, lastSameIndex))
}

// must be called with rf.mu held.
func (rf *Raft) leaderMaybeUpdateCommitIndex(index int) {
	if rf.role != RoleLeader ||
		rf.commitIndex >= index {
		return
	}

	n := len(rf.matchIndex)
	for i := index; i > rf.commitIndex; i-- {
		if rf.logs.entry(i).Term < rf.currentTerm {
			return
		}

		count := 1 // include leader
		for serverID := range rf.matchIndex {
			if serverID == rf.me {
				continue
			}

			if rf.matchIndex[serverID] >= i {
				count++
			}
		}

		if count > n/2 { // over majority
			rf.commitIndex = i
			return
		}
	}
}

func (rf *Raft) syncLogsToFollower(server int) {
	for true {
		rf.mu.Lock()
		if rf.role != RoleLeader {
			rf.mu.Unlock()
			return
		}

		nextIndex := rf.nextIndex[server]
		prevIndex := nextIndex - 1

		firstIndex := rf.logs.firstIndex()
		lastIndex := rf.logs.lastIndex()

		if prevIndex < firstIndex { // need to send snapshot
			args := InstallSnapshotArg{
				Term:              rf.currentTerm,
				LeaderID:          rf.me,
				LastIncludedIndex: rf.logs.LastIncludedIndex,
				LastIncludedTerm:  rf.logs.LastIncludedTerm,
				Data:              rf.snapshot,
			}
			reply := InstallSnapshotReply{}
			rf.dPrintf("send snapshot to [%v]", server)
			rf.mu.Unlock()

			if !rf.sendInstallSnapshot(server, &args, &reply) {
				return
			}

			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.mu.Unlock()
				return
			}
			if args.Term < rf.currentTerm || firstIndex < rf.logs.firstIndex() {
				rf.mu.Unlock()
				return
			}

			nextIndex = firstIndex + 1
			prevIndex = firstIndex
		}

		entries := append([]LogEntry{}, rf.logs.startFrom(nextIndex)...)

		args := AppendEntriesArg{
			Term:         rf.currentTerm,
			LeaderID:     rf.me,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  rf.logs.entry(prevIndex).Term,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		reply := AppendEntriesReply{}

		rf.dPrintf("sync logs to server %v: %+v", server, args)
		rf.mu.Unlock()

		if !rf.sendAppendEntries(server, &args, &reply) {
			return
		}

		rf.mu.Lock()
		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			rf.mu.Unlock()
			return
		} else if args.Term < rf.currentTerm { // stale response
			rf.mu.Unlock()
			return
		}

		if reply.Success {
			rf.nextIndex[server] = max(rf.nextIndex[server], lastIndex+1)
			rf.matchIndex[server] = max(rf.matchIndex[server], lastIndex)
			rf.leaderMaybeUpdateCommitIndex(lastIndex)
			rf.mu.Unlock()
			return
		}

		// failure
		if reply.XLen != -1 {
			rf.nextIndex[server] = reply.XLen
		} else if reply.XTerm != -1 {
			idx := rf.getTermLastIndex(reply.XTerm)
			if idx != -1 { // leader has XTerm
				rf.nextIndex[server] = idx + 1
			} else {
				rf.nextIndex[server] = reply.XIndex
			}
		} else {
			// would not be in here normally
			rf.nextIndex[server]--
		}

		rf.mu.Unlock()
	}
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArg, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

func (rf *Raft) heartbeatLoop() {
	for true {
		rf.broadcastReplicateSignal()

		time.Sleep(150 * time.Millisecond)
	}
}

func (rf *Raft) broadcastReplicateSignal() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != RoleLeader {
		return
	}

	for serverID := range rf.peers {
		if serverID == rf.me {
			continue
		}

		select {
		case rf.replicateSigs[serverID] <- true:
		default:
		}
	}
}

func (rf *Raft) applyToStateMachineLoop() {
	for true {
		rf.mu.Lock()
		commitIndex := rf.commitIndex
		lastApplied := rf.lastApplied

		if lastApplied >= commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		snapshot := rf.pendingSnapshot
		if snapshot != nil { // need to apply snapshot
			snapshotTerm := rf.logs.LastIncludedTerm
			snapshotIndex := rf.logs.LastIncludedIndex
			rf.pendingSnapshot = nil
			rf.mu.Unlock()

			rf.applyCh <- raftapi.ApplyMsg{
				SnapshotValid: true,
				Snapshot:      snapshot,
				SnapshotTerm:  snapshotTerm,
				SnapshotIndex: snapshotIndex,
			}

			rf.mu.Lock()
			rf.lastApplied = max(rf.lastApplied, snapshotIndex)
			rf.dPrintf("apply snapshot (lastApplied: %v)", rf.lastApplied)
			rf.mu.Unlock()
			continue
		}

		applyIndex := lastApplied + 1

		log := rf.logs.entry(applyIndex)
		rf.mu.Unlock()

		rf.applyCh <- raftapi.ApplyMsg{
			CommandValid: true,
			Command:      log.Command,
			CommandIndex: applyIndex,
		}

		rf.mu.Lock()
		rf.lastApplied = max(rf.lastApplied, applyIndex)
		rf.mu.Unlock()
	}
}

func (rf *Raft) printDebugInfoLoop() {
	if !Debug {
		return
	}

	for true {
		rf.mu.Lock()
		rf.dPrintf("commmitIndex: %v lastApplied: %v", rf.commitIndex, rf.lastApplied)
		rf.mu.Unlock()

		time.Sleep(50 * time.Millisecond)
	}
}

func (rf *Raft) startReplicationWorkers() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	for serverID := range rf.peers {
		if serverID == rf.me {
			continue
		}

		go func() {
			for range rf.replicateSigs[serverID] { // keep listening
				go rf.syncLogsToFollower(serverID)
			}
		}()
	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != RoleLeader {
		return -1, -1, false
	}

	index := rf.logs.lastIndex() + 1
	term := rf.currentTerm
	isLeader := true

	newEntry := LogEntry{
		Term:    term,
		Command: command,
	}
	rf.appendLogEntry([]LogEntry{newEntry})

	rf.dPrintf("append new entry: %v", newEntry)

	go rf.broadcastReplicateSignal()

	return index, term, isLeader
}

// must be called with rf.mu held.
func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.role = RoleFollower

	rf.dPrintf("become follower")
}

// must be called with rf.mu held.
func (rf *Raft) becomeLeader() {
	rf.role = RoleLeader
	rf.votedFor = rf.me
	rf.persist()

	rf.initMatchIndex()
	rf.initNextIndex()

	go rf.broadcastReplicateSignal()

	rf.dPrintf("become leader")
}

// must be called with rf.mu held.
func (rf *Raft) becomeCandidate(term int) {
	rf.role = RoleCandidate
	rf.currentTerm = term
	rf.votedFor = rf.me
	rf.persist()
	rf.dPrintf("become candidate")
}

func (rf *Raft) maybeStartElection() {
	rf.mu.Lock()
	if rf.role == RoleLeader || !time.Now().After(rf.electionTimeout) {
		rf.mu.Unlock()
		return
	}

	newTerm := rf.currentTerm + 1
	rf.becomeCandidate(newTerm)
	rf.resetElectionTimeout()

	lastLog, lastLogIndex := rf.logs.last()

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLog.Term,
	}
	rf.mu.Unlock()

	getVotes := 1
	for serverID := range rf.peers {
		if serverID == rf.me {
			continue
		}

		go func() {
			reply := RequestVoteReply{}
			ok := rf.sendRequestVote(serverID, &args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			rf.dPrintf("get vote reply from %v: %+v", reply, serverID)

			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}

			if reply.Term < rf.currentTerm ||
				rf.role != RoleCandidate ||
				!reply.VoteGranted {
				return
			}

			getVotes++
			if getVotes > len(rf.peers)/2 { // get majority votes
				rf.becomeLeader()
			}
		}()
	}
}

func (rf *Raft) electionLoop() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.maybeStartElection()

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// must be called with rf.mu held.
func (rf *Raft) appendLogEntry(entries []LogEntry) {
	if len(entries) == 0 {
		return
	}

	rf.logs.append(entries)
	rf.persist()
}

// 400 ~ 699 ms
func (rf *Raft) resetElectionTimeout() {
	timeout := time.Duration(400+rand.Intn(300)) * time.Millisecond
	rf.electionTimeout = time.Now().Add(timeout)
}

// must be called with rf.mu held.
func (rf *Raft) initMatchIndex() {
	for i := range rf.matchIndex {
		rf.matchIndex[i] = 0
	}
}

// must be called with rf.mu held.
func (rf *Raft) initNextIndex() {
	lastIndex := rf.logs.lastIndex()

	for i := range rf.nextIndex {
		rf.nextIndex[i] = lastIndex + 1
	}
}

// must be called with rf.mu held.
func (rf *Raft) initReplicateSignals() {
	sigs := make([]chan bool, len(rf.peers))
	for i := range sigs {
		sigs[i] = make(chan bool, 1)
	}
	rf.replicateSigs = sigs
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,

		currentTerm: 0,
		votedFor:    -1,
		logs: Logs{
			Entries:           []LogEntry{{Term: 0}}, // dummy entry,
			LastIncludedTerm:  0,
			LastIncludedIndex: 0,
		},

		role:            RoleFollower,
		commitIndex:     0,
		lastApplied:     0,
		applyCh:         applyCh,
		snapshot:        nil,
		pendingSnapshot: nil,

		nextIndex:     make([]int, len(peers)),
		matchIndex:    make([]int, len(peers)),
		replicateSigs: make([]chan bool, len(peers)),
	}
	rf.initReplicateSignals()
	rf.resetElectionTimeout()

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState(), persister.ReadSnapshot())

	// start ticker goroutine to start elections
	go rf.electionLoop()

	go rf.heartbeatLoop()

	go rf.applyToStateMachineLoop()

	go rf.startReplicationWorkers()

	go rf.printDebugInfoLoop()

	return rf
}
