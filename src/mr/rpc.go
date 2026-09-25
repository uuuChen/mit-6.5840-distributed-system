package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type RequestTaskArgs struct{}

type RequestTaskReply struct {
	Type         TaskType
	TaskID       int
	FileNames    []string // for map
	MapTaskCount int      // for reduce
	ReduceN      int
}

type CompleteTaskArgs struct {
	TaskID int
}

type CompleteTaskReply struct {
}
