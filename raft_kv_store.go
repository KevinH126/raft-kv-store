package main

import (
	"crypto/rand"
	"encoding/gob"
	"flag"
	"fmt"
	"maps"
	"math/big"
	mathrand "math/rand"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	follower = iota
	candidate
	leader
)

const (
	heartbeat      = 75 * time.Millisecond
	peerTimeout    = 250 * time.Millisecond
	requestTimeout = 850 * time.Millisecond
	checkpointSize = 256
	noVote         = -1
	skipVote       = -2
)

type requestID struct {
	Clerk ClerkId
	Seq   Seq
}

type logEntry struct {
	Term int
	Args ClientArgs
}

type hardState struct {
	ID       uint64
	Genesis  []uint64
	Term     int
	VotedFor int
	Ready    bool
}

type checkpoint struct {
	Index   int
	Term    int
	Store   map[string]string
	Replies map[requestID]ClientReply
}

type logState struct {
	Base    checkpoint
	Entries []logEntry
	Record  int
}

type logChange struct {
	From    int
	Entries []logEntry
}

type PeerStatus struct {
	ID      uint64
	Genesis []uint64
	Term    int
}

type VoteArgs struct {
	Term      int
	Candidate int
	LastIndex int
	LastTerm  int
}

type VoteReply struct {
	Term    int
	Granted bool
}

type AppendEntriesArgs struct {
	Term         int
	Leader       int
	PrevIndex    int
	PrevTerm     int
	Entries      []logEntry
	LeaderCommit int
	Base         *checkpoint
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	Next    int
	Ready   bool
}

/*
KVServer is one server in the cluster. peers is the full list of
server RPC addresses including this one, and me is this server's
index into peers. dataDir is a directory on local disk you own; use
it for any persistent state your design needs (log, hard state,
snapshots, whatever).

A crashed server is "restarted" by throwing this object away and
constructing a new one with the same dataDir and the same peers
list.
*/
type KVServer struct {
	mu      sync.Mutex
	peers   []string
	me      int
	dataDir string
	dead    int32

	hard        hardState
	log         []logEntry
	base        checkpoint
	record      int
	store       map[string]string
	replies     map[requestID]ClientReply
	commitIndex int

	role       int
	leaderID   int
	votes      int
	electionAt time.Time
	nextIndex  []int
	matchIndex []int
	replicate  []chan struct{}
	changed    chan struct{}
	done       chan struct{}
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	kv := &KVServer{
		peers:      peers,
		me:         me,
		dataDir:    dataDir,
		store:      make(map[string]string),
		replies:    make(map[requestID]ClientReply),
		leaderID:   -1,
		nextIndex:  make([]int, len(peers)),
		matchIndex: make([]int, len(peers)),
		replicate:  make([]chan struct{}, len(peers)),
		changed:    make(chan struct{}),
		done:       make(chan struct{}),
	}
	if !kv.diskOK(kv.load()) {
		return kv
	}
	kv.resetElection()
	for peer := range peers {
		if peer != me {
			kv.replicate[peer] = make(chan struct{}, 1)
		}
	}
	for peer := range peers {
		if peer != me {
			go kv.replicationLoop(peer)
		}
	}
	go kv.electionLoop()
	if !kv.hard.Ready {
		go kv.joinLoop()
	}
	return kv
}

/*
ClientRequest handles Get, Put, and Append. Your implementation
decides when to accept, when to reject with ErrWrongLeader, and how
to produce the reply. At most once semantics keyed on (ClerkId, Seq)
are required: a retried request with the same key returns the same
reply as the first time.
*/
func (kv *KVServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.isDead() || kv.role != leader {
		*reply = kv.redirect()
		return nil
	}
	id := requestID{args.ClerkId, args.Seq}
	if saved, ok := kv.replies[id]; ok {
		*reply = saved
		return nil
	}
	term := kv.hard.Term
	if !kv.pending(id) {
		entry := logEntry{Term: term, Args: args}
		if !kv.changeLog(kv.lastIndex()+1, []logEntry{entry}) {
			*reply = ClientReply{Err: ErrShutdown}
			return nil
		}
		kv.advanceCommit()
		kv.wakeFollowers()
	}

	timer := time.NewTimer(requestTimeout)
	defer timer.Stop()
	for !kv.isDead() && kv.role == leader && kv.hard.Term == term {
		if saved, ok := kv.replies[id]; ok {
			*reply = saved
			return nil
		}
		changed := kv.changed
		kv.mu.Unlock()
		select {
		case <-changed:
			kv.mu.Lock()
		case <-timer.C:
			kv.mu.Lock()
			*reply = ClientReply{Err: ErrTimeout}
			return nil
		}
	}
	*reply = kv.redirect()
	return nil
}

/*
Kill marks this server dead. Goroutines should notice via
kv.isDead() and exit. RPC handlers should return ErrShutdown after
Kill.
*/
func (kv *KVServer) Kill() {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.stop()
}

func (kv *KVServer) isDead() bool {
	return atomic.LoadInt32(&kv.dead) != 0
}

/*
Clerk is the client side helper. It hides which server is currently
leader, retries on timeouts, and guarantees at most once via
(ClerkId, Seq).

Given the full server list, a sensible Clerk remembers the last
known leader and tries it first before probing others.
*/
type Clerk struct {
	mu      sync.Mutex
	servers []string
	id      ClerkId
	seq     uint64

	leader int
	link   rpcLink
}

/*
MakeClerk returns a new Clerk. ClerkId must be unique across all
client processes that will ever share this cluster. A random 64 bit
value from crypto/rand is the usual answer. A per process counter
alone is not enough; see the P2 Piazza thread.
*/
func MakeClerk(servers []string) *Clerk {
	return &Clerk{servers: servers, id: ClerkId(randomID())}
}

/*
nextSeq returns a fresh per clerk sequence number. A retry reuses
the Seq of the original.
*/
func (ck *Clerk) nextSeq() Seq {
	return Seq(atomic.AddUint64(&ck.seq, 1))
}

/*
Get returns the current value for key, or "" if missing. Keeps
retrying through timeouts and leader changes. Must be linearizable
with respect to Puts and Appends.
*/
func (ck *Clerk) Get(key string) string {
	return ck.request(OpGet, key, "")
}

/* Put overwrites the value for key. */
func (ck *Clerk) Put(key, value string) {
	ck.request(OpPut, key, value)
}

/*
Append concatenates value to the current value for key and returns
the prior value (the value before this append was applied). A
retried Append must return the same prior value the first attempt
returned.
*/
func (ck *Clerk) Append(key, value string) string {
	return ck.request(OpAppend, key, value)
}

type rpcLink struct {
	conn   net.Conn
	client *rpc.Client
	addr   string
}

func (link *rpcLink) close() {
	if link.client != nil {
		link.client.Close()
		link.client = nil
	}
}

func (link *rpcLink) call(addr, method string, args, reply any, timeout time.Duration) error {
	if link.client == nil || link.addr != addr {
		link.close()
		conn, err := net.DialTimeout("tcp", addr, timeout)
		if err != nil {
			return err
		}
		link.addr = addr
		link.conn = conn
		link.client = rpc.NewClient(conn)
	}
	err := link.conn.SetDeadline(time.Now().Add(timeout))
	if err == nil {
		err = link.client.Call("KVServer."+method, args, reply)
	}
	if err != nil {
		link.close()
	}
	return err
}

func (ck *Clerk) request(op, key, value string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	args := ClientArgs{Op: op, Key: key, Value: value, ClerkId: ck.id, Seq: ck.nextSeq()}
	for {
		for range ck.servers {
			var reply ClientReply
			err := ck.link.call(ck.servers[ck.leader], "ClientRequest", args, &reply, requestTimeout+peerTimeout)
			if err == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
				return reply.Value
			}
			ck.leader = (ck.leader + 1) % len(ck.servers)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func randomID() uint64 {
	id, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	if err != nil {
		panic(err)
	}
	return id.Uint64()
}

func (kv *KVServer) redirect() ClientReply {
	if kv.isDead() {
		return ClientReply{Err: ErrShutdown}
	}
	reply := ClientReply{Err: ErrWrongLeader}
	if kv.leaderID >= 0 {
		reply.LeaderHint = kv.peers[kv.leaderID]
	}
	return reply
}

func (kv *KVServer) stop() {
	if !kv.isDead() {
		atomic.StoreInt32(&kv.dead, 1)
		close(kv.done)
		kv.notify()
	}
}

func (kv *KVServer) notify() {
	close(kv.changed)
	kv.changed = make(chan struct{})
}

func (kv *KVServer) wakeFollowers() {
	for _, wake := range kv.replicate {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (kv *KVServer) resetElection() {
	delay := 350 + mathrand.Intn(250)
	kv.electionAt = time.Now().Add(time.Duration(delay) * time.Millisecond)
}

func (kv *KVServer) follow(term, leaderID int) bool {
	if term > kv.hard.Term {
		kv.hard.Term = term
		kv.hard.VotedFor = noVote
		if !kv.saveHard() {
			return false
		}
	}
	if kv.role != follower {
		kv.notify()
	}
	kv.role = follower
	kv.leaderID = leaderID
	kv.resetElection()
	return true
}

func (kv *KVServer) electionLoop() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-kv.done:
			return
		case <-ticker.C:
			kv.mu.Lock()
			if !kv.isDead() && kv.hard.Ready && kv.role != leader && time.Now().After(kv.electionAt) {
				kv.startElection()
			}
			kv.mu.Unlock()
		}
	}
}

func (kv *KVServer) startElection() {
	kv.hard.Term++
	kv.hard.VotedFor = kv.me
	if !kv.saveHard() {
		return
	}
	kv.role = candidate
	kv.leaderID = -1
	kv.votes = 1
	kv.resetElection()
	if kv.votes > len(kv.peers)/2 {
		kv.becomeLeader()
		return
	}
	last := kv.lastIndex()
	args := VoteArgs{Term: kv.hard.Term, Candidate: kv.me, LastIndex: last, LastTerm: kv.termAt(last)}
	for i, addr := range kv.peers {
		if i != kv.me {
			go kv.askForVote(addr, args)
		}
	}
}

func (kv *KVServer) askForVote(addr string, args VoteArgs) {
	var link rpcLink
	defer link.close()
	var reply VoteReply
	if link.call(addr, "RequestVote", args, &reply, peerTimeout) != nil {
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return
	}
	if reply.Term > kv.hard.Term {
		kv.follow(reply.Term, -1)
		return
	}
	if kv.role == candidate && kv.hard.Term == args.Term && reply.Granted {
		kv.votes++
		if kv.votes > len(kv.peers)/2 {
			kv.becomeLeader()
		}
	}
}

func (kv *KVServer) RequestVote(args VoteArgs, reply *VoteReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return fmt.Errorf("%s", ErrShutdown)
	}
	*reply = VoteReply{Term: kv.hard.Term}
	if !kv.hard.Ready || args.Term < kv.hard.Term {
		return nil
	}
	if args.Term > kv.hard.Term && !kv.follow(args.Term, -1) {
		return fmt.Errorf("%s", ErrShutdown)
	}
	reply.Term = kv.hard.Term
	last := kv.lastIndex()
	lastTerm := kv.termAt(last)
	upToDate := args.LastTerm > lastTerm || (args.LastTerm == lastTerm && args.LastIndex >= last)
	if upToDate && (kv.hard.VotedFor == noVote || kv.hard.VotedFor == args.Candidate) {
		kv.hard.VotedFor = args.Candidate
		if !kv.saveHard() {
			return fmt.Errorf("%s", ErrShutdown)
		}
		kv.resetElection()
		reply.Granted = true
	}
	return nil
}

func (kv *KVServer) becomeLeader() {
	kv.role = leader
	kv.leaderID = kv.me
	next := kv.lastIndex() + 1
	for peer := range kv.peers {
		kv.nextIndex[peer] = next
		kv.matchIndex[peer] = 0
	}
	if kv.changeLog(next, []logEntry{{Term: kv.hard.Term}}) {
		kv.advanceCommit()
		kv.wakeFollowers()
	}
}

func (kv *KVServer) Status(_ struct{}, reply *PeerStatus) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return fmt.Errorf("%s", ErrShutdown)
	}
	*reply = PeerStatus{ID: kv.hard.ID, Genesis: kv.hard.Genesis, Term: kv.hard.Term}
	return nil
}

func (kv *KVServer) joinLoop() {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		if kv.tryJoin() {
			return
		}
		select {
		case <-kv.done:
			return
		case <-ticker.C:
		}
	}
}

func (kv *KVServer) tryJoin() bool {
	kv.mu.Lock()
	term := kv.hard.Term
	genesis := kv.hard.Genesis
	id := kv.hard.ID
	canJoin := kv.commitIndex > 0 && kv.termAt(kv.commitIndex) == term
	kv.mu.Unlock()
	if genesis != nil && !canJoin {
		return false
	}

	ids := make([]uint64, len(kv.peers))
	ids[kv.me] = id
	allReached := true
	maxTerm := term
	for peer, addr := range kv.peers {
		if peer == kv.me {
			continue
		}
		var link rpcLink
		var status PeerStatus
		err := link.call(addr, "Status", struct{}{}, &status, peerTimeout)
		link.close()
		if err != nil {
			allReached = false
			continue
		}
		ids[peer] = status.ID
		maxTerm = max(maxTerm, status.Term)
		if len(status.Genesis) != 0 {
			genesis = status.Genesis
		}
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return true
	}
	if genesis == nil && kv.me == 0 && allReached {
		genesis = ids
	}
	if genesis == nil {
		return false
	}
	if kv.hard.Genesis == nil {
		kv.hard.Genesis = genesis
		if genesis[kv.me] == id {
			kv.hard.Ready = true
			kv.resetElection()
		}
		if !kv.saveHard() || kv.hard.Ready {
			return true
		}
	}
	if canJoin && allReached && kv.hard.Term == term && maxTerm == term {
		kv.hard.Ready = true
		kv.hard.VotedFor = skipVote
		kv.resetElection()
		kv.saveHard()
		return true
	}
	return false
}

func (kv *KVServer) lastIndex() int {
	return kv.base.Index + len(kv.log)
}

func (kv *KVServer) entryAt(index int) logEntry {
	return kv.log[index-kv.base.Index-1]
}

func (kv *KVServer) termAt(index int) int {
	if index == kv.base.Index {
		return kv.base.Term
	}
	return kv.entryAt(index).Term
}

func (kv *KVServer) pending(id requestID) bool {
	for index := kv.commitIndex + 1; index <= kv.lastIndex(); index++ {
		args := kv.entryAt(index).Args
		if args.Op != "" && args.ClerkId == id.Clerk && args.Seq == id.Seq {
			return true
		}
	}
	return false
}

func (kv *KVServer) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return fmt.Errorf("%s", ErrShutdown)
	}
	*reply = AppendEntriesReply{Term: kv.hard.Term, Ready: kv.hard.Ready}
	if args.Term < kv.hard.Term {
		return nil
	}
	if !kv.follow(args.Term, args.Leader) {
		return fmt.Errorf("%s", ErrShutdown)
	}
	reply.Term = kv.hard.Term
	if args.Base != nil {
		reply.Success = kv.installBase(*args.Base)
		return nil
	}
	if args.PrevIndex < kv.base.Index {
		reply.Next = kv.base.Index + 1
		return nil
	}
	if args.PrevIndex > kv.lastIndex() {
		reply.Next = kv.lastIndex() + 1
		return nil
	}
	if kv.termAt(args.PrevIndex) != args.PrevTerm {
		reply.Next = args.PrevIndex
		return nil
	}

	for i, entry := range args.Entries {
		index := args.PrevIndex + i + 1
		if index > kv.lastIndex() || kv.termAt(index) != entry.Term {
			if !kv.changeLog(index, args.Entries[i:]) {
				return fmt.Errorf("%s", ErrShutdown)
			}
			break
		}
	}
	matched := args.PrevIndex + len(args.Entries)
	kv.commitThrough(min(args.LeaderCommit, matched))
	reply.Success = !kv.isDead()
	return nil
}

func (kv *KVServer) replicationLoop(peer int) {
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	var link rpcLink
	defer link.close()
	for {
		select {
		case <-kv.done:
			return
		case <-ticker.C:
		case <-kv.replicate[peer]:
		}
		for kv.replicateTo(peer, &link) {
		}
	}
}

func (kv *KVServer) replicateTo(peer int, link *rpcLink) bool {
	kv.mu.Lock()
	if kv.isDead() || kv.role != leader {
		kv.mu.Unlock()
		return false
	}
	next := kv.nextIndex[peer]
	args := AppendEntriesArgs{Term: kv.hard.Term, Leader: kv.me, LeaderCommit: kv.commitIndex}
	matched := kv.lastIndex()
	if next <= kv.base.Index {
		base := kv.base
		args.Base = &base
		matched = base.Index
	} else {
		args.PrevIndex = next - 1
		args.PrevTerm = kv.termAt(next - 1)
		args.Entries = append([]logEntry(nil), kv.log[next-kv.base.Index-1:]...)
	}
	kv.mu.Unlock()

	var reply AppendEntriesReply
	if link.call(kv.peers[peer], "AppendEntries", args, &reply, peerTimeout) != nil {
		return false
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.isDead() {
		return false
	}
	if reply.Term > kv.hard.Term {
		kv.follow(reply.Term, -1)
		return false
	}
	if kv.role != leader || kv.hard.Term != args.Term {
		return false
	}
	if !reply.Ready {
		kv.matchIndex[peer] = 0
	}
	if !reply.Success {
		if reply.Next > 0 && reply.Next != next {
			kv.nextIndex[peer] = reply.Next
			return true
		}
		return false
	}
	kv.nextIndex[peer] = matched + 1
	if reply.Ready {
		kv.matchIndex[peer] = matched
		kv.advanceCommit()
	}
	return matched < kv.lastIndex()
}

func (kv *KVServer) advanceCommit() {
	for index := kv.lastIndex(); index > kv.commitIndex && kv.termAt(index) == kv.hard.Term; index-- {
		count := 1
		for peer, matched := range kv.matchIndex {
			if peer != kv.me && matched >= index {
				count++
			}
		}
		if count > len(kv.peers)/2 {
			kv.commitThrough(index)
			kv.wakeFollowers()
			return
		}
	}
}

func (kv *KVServer) commitThrough(index int) {
	if index <= kv.commitIndex {
		return
	}
	for kv.commitIndex < index {
		kv.commitIndex++
		kv.apply(kv.entryAt(kv.commitIndex).Args)
	}
	if kv.commitIndex-kv.base.Index >= checkpointSize {
		base := checkpoint{
			Index:   kv.commitIndex,
			Term:    kv.termAt(kv.commitIndex),
			Store:   kv.store,
			Replies: kv.replies,
		}
		kv.installBase(base)
	}
	kv.notify()
}

func (kv *KVServer) apply(args ClientArgs) {
	id := requestID{args.ClerkId, args.Seq}
	if _, applied := kv.replies[id]; applied || args.Op == "" {
		return
	}
	reply := ClientReply{Err: OK}
	switch args.Op {
	case OpGet:
		value, exists := kv.store[args.Key]
		reply.Value = value
		if !exists {
			reply.Err = ErrNoKey
		}
	case OpPut:
		kv.store[args.Key] = args.Value
	case OpAppend:
		reply.Value = kv.store[args.Key]
		kv.store[args.Key] = reply.Value + args.Value
	}
	kv.replies[id] = reply
}

func (kv *KVServer) CommitCount() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.commitIndex
}

func readGob(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return gob.NewDecoder(file).Decode(value)
}

func writeGob(path string, value any) error {
	temp := path + ".tmp"
	file, err := os.Create(temp)
	if err != nil {
		return err
	}
	err = gob.NewEncoder(file).Encode(value)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(temp, path)
}

func (kv *KVServer) diskOK(err error) bool {
	if err != nil {
		fmt.Fprintln(os.Stderr, "raft storage:", err)
		kv.stop()
	}
	return err == nil
}

func (kv *KVServer) hardPath() string {
	return filepath.Join(kv.dataDir, "term.gob")
}

func (kv *KVServer) checkpointPath() string {
	return filepath.Join(kv.dataDir, "checkpoint.gob")
}

func (kv *KVServer) recordPath(record int) string {
	return filepath.Join(kv.dataDir, fmt.Sprintf("%012d.gob", record))
}

func recordNumber(name string) int {
	number, _ := strconv.Atoi(strings.TrimSuffix(name, ".gob"))
	return number
}

func (kv *KVServer) saveHard() bool {
	return kv.diskOK(writeGob(kv.hardPath(), kv.hard))
}

func (kv *KVServer) load() error {
	if err := os.MkdirAll(kv.dataDir, 0700); err != nil {
		return err
	}
	err := readGob(kv.hardPath(), &kv.hard)
	if os.IsNotExist(err) {
		kv.hard = hardState{ID: randomID(), VotedFor: noVote}
		err = writeGob(kv.hardPath(), kv.hard)
	}
	if err != nil {
		return err
	}

	var saved logState
	err = readGob(kv.checkpointPath(), &saved)
	if err == nil {
		kv.restoreBase(saved.Base, saved.Entries)
		kv.record = saved.Record
	} else if !os.IsNotExist(err) {
		return err
	}

	files, err := os.ReadDir(kv.dataDir)
	if err != nil {
		return err
	}
	for _, file := range files {
		record := recordNumber(file.Name())
		if record <= kv.record {
			continue
		}
		var change logChange
		if err := readGob(kv.recordPath(record), &change); err != nil {
			return err
		}
		kv.replaceSuffix(change.From, change.Entries)
		kv.record = record
	}
	return nil
}

func (kv *KVServer) changeLog(from int, entries []logEntry) bool {
	if !kv.diskOK(writeGob(kv.recordPath(kv.record+1), logChange{From: from, Entries: entries})) {
		return false
	}
	kv.record++
	kv.replaceSuffix(from, entries)
	return true
}

func (kv *KVServer) replaceSuffix(from int, entries []logEntry) {
	kv.log = append(kv.log[:from-kv.base.Index-1], entries...)
}

func (kv *KVServer) installBase(base checkpoint) bool {
	if base.Index <= kv.base.Index || base.Index < kv.commitIndex {
		return true
	}
	var suffix []logEntry
	if base.Index <= kv.lastIndex() && kv.termAt(base.Index) == base.Term {
		suffix = append([]logEntry(nil), kv.log[base.Index-kv.base.Index:]...)
	}
	state := logState{Base: base, Entries: suffix, Record: kv.record}
	if !kv.diskOK(writeGob(kv.checkpointPath(), state)) {
		return false
	}
	kv.restoreBase(base, suffix)

	files, err := os.ReadDir(kv.dataDir)
	if !kv.diskOK(err) {
		return false
	}
	for _, file := range files {
		record := recordNumber(file.Name())
		if record > 0 && record <= kv.record && !kv.diskOK(os.Remove(kv.recordPath(record))) {
			return false
		}
	}
	return true
}

func (kv *KVServer) restoreBase(base checkpoint, suffix []logEntry) {
	kv.base = base
	kv.log = suffix
	kv.commitIndex = base.Index
	kv.store = maps.Clone(base.Store)
	kv.replies = maps.Clone(base.Replies)
	if kv.store == nil {
		kv.store = make(map[string]string)
	}
	if kv.replies == nil {
		kv.replies = make(map[requestID]ClientReply)
	}
}

func main() {
	mode := flag.String("mode", "", "kvserver | clerk")
	addr := flag.String("addr", "", "kvserver: this server's RPC address, e.g. localhost:9001")
	me := flag.Int("me", -1, "kvserver: this server's index into -peers")
	peersCSV := flag.String("peers", "", "kvserver / clerk: comma-separated full peer list")
	dataDir := flag.String("data", "", "kvserver: directory for persistent state (created if missing)")
	op := flag.String("op", "", "clerk: get | put | append")
	key := flag.String("key", "", "clerk: key")
	val := flag.String("val", "", "clerk: value for put/append")
	flag.Parse()

	switch *mode {
	case "kvserver":
		if *addr == "" || *me < 0 || *peersCSV == "" || *dataDir == "" {
			die("kvserver mode needs -addr -me -peers -data")
		}
		kv := MakeKVServer(splitCSV(*peersCSV), *me, *dataDir)
		rpc.Register(kv)
		serveForever(*addr)
	case "clerk":
		if *peersCSV == "" || *op == "" || *key == "" {
			die("clerk mode needs -peers -op -key")
		}
		ck := MakeClerk(splitCSV(*peersCSV))
		switch *op {
		case "get":
			fmt.Println(ck.Get(*key))
		case "put":
			ck.Put(*key, *val)
		case "append":
			fmt.Println(ck.Append(*key, *val))
		default:
			die("unknown -op: " + *op)
		}
	default:
		die("set -mode to kvserver or clerk")
	}
}

func die(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}

/* net.Listen on tcp addr, loop over rpc.Accept. */
func serveForever(addr string) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		die(fmt.Sprintf("listen on %s: %v", addr, err))
	}
	defer listener.Close()
	rpc.Accept(listener)
}

/* Split a comma separated string, trim whitespace. */
func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}
