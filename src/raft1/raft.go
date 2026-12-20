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
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

type NodeRole string

const (
	RoleLeader    NodeRole = "leader"
	RoleFollower  NodeRole = "follower"
	RoleCandidate NodeRole = "candidate"
)

type LogEntry struct {
	Command interface{}
	Term    int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	role      NodeRole
	log       []LogEntry
	term      int
	votedFor  int
	lastHeard time.Time

	//3B
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int
	applyCh     chan raftapi.ApplyMsg
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool
	// Your code here (3A).

	term = rf.term
	isleader = rf.role == RoleLeader
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.term)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var term int
	var votedFor int
	var log []LogEntry
	if d.Decode(&term) != nil ||
	   d.Decode(&votedFor) != nil || d.Decode(&log) != nil {
	  return
	} else {
	  rf.term = term
	  rf.votedFor = votedFor
	  rf.log = log
	}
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

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	ID           int
	Term         int
	LastLogTerm  int
	LastLogIndex int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	IsVoted bool
	Term    int
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.term {
		reply.IsVoted = false
		reply.Term = rf.term
		rf.persist()
		return
	}

	if args.Term > rf.term {
		rf.term = args.Term
		rf.votedFor = -1
		rf.role = RoleFollower
	}

	lastIndex := len(rf.log) - 1
	lastTerm := rf.log[len(rf.log)-1]

	isVoteCandidateValid := rf.votedFor == -1 || rf.votedFor == args.ID
	logCandidateIsNewer := (args.LastLogTerm == lastTerm.Term && args.LastLogIndex >= lastIndex) ||
		args.LastLogTerm > lastTerm.Term

	if isVoteCandidateValid && logCandidateIsNewer {
		rf.votedFor = args.ID
		rf.lastHeard = time.Now()
		reply.IsVoted = true
	} else {
		reply.IsVoted = false
	}
	reply.Term = rf.term
	defer rf.persist()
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
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist()

	term = rf.term
	if rf.role != RoleLeader {
		isLeader = false
		return index, term, isLeader
	}

	log := LogEntry{}
	log.Command = command
	log.Term = rf.term

	rf.log = append(rf.log, log)
	index = len(rf.log) - 1

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		timeout := time.Duration(500+rand.Int63()%500) * time.Millisecond
		startElection := rf.role != RoleLeader && time.Since(rf.lastHeard) > time.Duration(timeout)
		rf.mu.Unlock()

		if startElection {
			rf.startElection()
		}
		// pause for a random amount of time between 50 and 350
		// milliseconds.timeout
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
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
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).
	rf.role = RoleFollower
	rf.log = []LogEntry{{
		Command: nil,
		Term:    0,
	}}
	rf.term = 0
	rf.votedFor = -1
	rf.lastHeard = time.Now()

	// 3B
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	rf.applyCh = applyCh

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	go rf.applier()

	return rf
}

func (rf *Raft) startElection() {
	rf.mu.Lock()

	rf.role = RoleCandidate
	rf.term++
	rf.votedFor = rf.me
	rf.lastHeard = time.Now()
	rf.persist()

	args := new(RequestVoteArgs)

	args.ID = rf.me
	args.Term = rf.term
	args.LastLogIndex = len(rf.log) - 1
	args.LastLogTerm = rf.log[len(rf.log)-1].Term
	currTerm := rf.term
	votes := 1

	rf.mu.Unlock()

	for idx := range rf.peers {
		if idx == rf.me {
			continue
		}
		go func(peer int) {
			reply := new(RequestVoteReply)
			if ok := rf.sendRequestVote(peer, args, reply); !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.term {
				rf.term = reply.Term
				rf.votedFor = -1
				rf.role = RoleFollower
				defer rf.persist()
				return
			}

			if rf.role != RoleCandidate || rf.term != currTerm {
				return
			}

			if reply.IsVoted {
				votes++
				if votes > len(rf.peers)/2 {
					rf.role = RoleLeader

					for i := range len(rf.peers) {
						rf.nextIndex[i] = len(rf.log)
						rf.matchIndex[i] = 0
					}

					go rf.startHeartBeatLoop(rf.term)
				}
			}
		}(idx)
	}
}

type AppendEntriesArgs struct {
	ID   int
	Term int

	// 3B
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.term {
		reply.Term = rf.term
		reply.Success = false
		rf.persist()
		return
	}

	if args.Term > rf.term {
		rf.term = args.Term
		rf.votedFor = -1
	}

	rf.role = RoleFollower
	rf.lastHeard = time.Now()

	reply.Term = rf.term

	defer rf.persist()

	// 3B
	if args.PrevLogIndex >= len(rf.log) {
		reply.Success = false
		return
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}

	for i := 0; i < len(args.Entries); i++ {
		position := args.PrevLogIndex + 1 + i
		entry := args.Entries[i]

		if position < len(rf.log) {
			if rf.log[position].Term != entry.Term {
				rf.log = rf.log[:position]
				rf.log = append(rf.log, entry)
			}
		} else {
			rf.log = append(rf.log, entry)
		}

	}

	lastIdx := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, lastIdx)
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

func (rf *Raft) startHeartBeatLoop(leaderTerm int) {
	for {
		rf.mu.Lock()
		if rf.role != RoleLeader || rf.term != leaderTerm {
			rf.mu.Unlock()
			return
		}

		argsListIdx := make([]*AppendEntriesArgs, len(rf.peers))
		for idx := range rf.peers {
			if idx == rf.me {
				continue
			}

			args := new(AppendEntriesArgs)
			args.ID = rf.me
			args.Term = rf.term
			next := rf.nextIndex[idx]
			args.PrevLogIndex = next - 1
			args.PrevLogTerm = rf.log[args.PrevLogIndex].Term
			args.Entries = append([]LogEntry{}, rf.log[next:]...)
			args.LeaderCommit = rf.commitIndex

			argsListIdx[idx] = args
		}
		rf.mu.Unlock()

		for idx := range rf.peers {
			if idx == rf.me {
				continue
			}
			go func(peerIdx int, args *AppendEntriesArgs) {
				reply := new(AppendEntriesReply)
				if ok := rf.sendAppendEntries(peerIdx, args, reply); !ok {
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()

				if reply.Term > rf.term {
					rf.role = RoleFollower
					rf.term = reply.Term
					rf.votedFor = -1
					return
				}

				if rf.role != RoleLeader || rf.term != leaderTerm {
					return
				}

				if reply.Success {
					newIdx := args.PrevLogIndex + len(args.Entries)
					if newIdx > rf.matchIndex[peerIdx] {
						rf.matchIndex[peerIdx] = newIdx
						rf.nextIndex[peerIdx] = newIdx + 1
					}

					for i := len(rf.log) - 1; i >= rf.commitIndex+1; i-- {
						if rf.log[i].Term == rf.term {
							count := 1
							for pId := range rf.peers {
								if pId == rf.me {
									continue
								}

								if rf.matchIndex[pId] >= i {
									count++
								}
							}
							if count > len(rf.peers)/2 {
								rf.commitIndex = i
								break
							}

						}
					}
				} else {
					if rf.nextIndex[peerIdx] > 1 {
						rf.nextIndex[peerIdx]--
					}
				}
			}(idx, argsListIdx[idx])
		}
		time.Sleep(120 * time.Millisecond)
	}
}

func (rf *Raft) applier(){
	for{
		rf.mu.Lock()

		msgs := []raftapi.ApplyMsg{}
		for rf.lastApplied < rf.commitIndex{
			rf.lastApplied++

			msg := raftapi.ApplyMsg{
				CommandValid: true,
				Command: rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,	
			}
			msgs = append(msgs, msg)
		}
		rf.mu.Unlock()

		for _, v := range msgs{
			rf.applyCh <- v
		}

		time.Sleep(10 * time.Millisecond)
	}
}