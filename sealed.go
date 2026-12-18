/*
sealed.go

Client facing RPC wire types. Do not modify. We diff your copy
against the reference before grading.

Unlike P2 this file only fixes the client facing format. The
server to server protocol is your design. Add any inter server
RPC types in p3.go.
*/

package main

type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrNetwork     Err = "ErrNetwork"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrShutdown    Err = "ErrShutdown"
)

const (
	OpGet    = "Get"
	OpPut    = "Put"
	OpAppend = "Append"
)

/*
ClerkId identifies a client process for its lifetime. Generated once
at MakeClerk from crypto/rand and carried on every request. The pair
(ClerkId, Seq) is the at most once key.
*/
type ClerkId uint64

/*
Seq is a monotonically increasing sequence number within one Clerk.
A retry reuses the same (ClerkId, Seq).
*/
type Seq uint64

type ClientArgs struct {
	Op      string
	Key     string
	Value   string
	ClerkId ClerkId
	Seq     Seq
}

type ClientReply struct {
	Err        Err
	Value      string
	LeaderHint string
}
