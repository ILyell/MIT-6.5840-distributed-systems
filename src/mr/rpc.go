package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

// example to show how to declare the arguments
// and reply for an RPC.
type JobType int

const (
	JobMap JobType = iota
	JobReduce
)

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type JobReply struct {
	FileName string
	JobType  JobType
}

type JobArgs struct {
	Limit int
}

type RegisterArgs struct {
}

type RegisterReply struct {
	Id      int
	Success bool
}

type DoneArgs struct {
	WorkerId    int
	JobFileName string
	NewFileName string
	JobType     JobType
}

type DoneReply struct {
}

type Job struct {
}
