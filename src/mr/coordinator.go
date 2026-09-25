package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskStatus string

const (
	TaskStatusWaiting    TaskStatus = "waiting"
	TaskStatusProcessing TaskStatus = "processing"
	TaskStatusCompleted  TaskStatus = "completed"
)

type Task struct {
	ID                 int
	Status             TaskStatus
	Type               TaskType
	FileNames          []string
	ProcessingDeadline time.Time
}

func (t *Task) CanAssign() bool {
	if t.IsCompleted() {
		return false
	}

	if t.Status == TaskStatusWaiting || t.ProcessingExpired() {
		return true
	}

	return false
}

func (t *Task) ProcessingExpired() bool {
	return t.Status == TaskStatusProcessing && time.Now().After(t.ProcessingDeadline)
}

func (t *Task) IsCompleted() bool {
	return t.Status == TaskStatusCompleted
}

type TaskType string

const (
	TaskTypeMap    TaskType = "map"
	TaskTypeReduce TaskType = "reduce"
)

type Phase string

const (
	PhaseMap    Phase = "map"
	PhaseReduce Phase = "reduce"
	PhaseDone   Phase = "done"
)

type Coordinator struct {
	// Your definitions here.
	FilesCount  int
	MapTasks    []Task
	ReduceTasks []Task
	Phase       Phase
	ReduceN     int
	Mu          sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) AssignMapTask(reply *RequestTaskReply) error {
	for i := range c.MapTasks {
		task := &c.MapTasks[i]

		if !task.CanAssign() {
			continue
		}
		task.Status = TaskStatusProcessing
		task.ProcessingDeadline = time.Now().Add(10 * time.Second)

		*reply = RequestTaskReply{
			Type:      task.Type,
			TaskID:    task.ID,
			FileNames: task.FileNames,
			ReduceN:   c.ReduceN,
		}
		return nil
	}

	return nil
}

func (c *Coordinator) AssignReduceTask(reply *RequestTaskReply) error {
	for i := range c.ReduceTasks {
		task := &c.ReduceTasks[i]

		if !task.CanAssign() {
			continue
		}
		task.Status = TaskStatusProcessing
		task.ProcessingDeadline = time.Now().Add(10 * time.Second)

		*reply = RequestTaskReply{
			Type:         task.Type,
			TaskID:       task.ID,
			MapTaskCount: c.FilesCount,
		}
		return nil
	}

	return nil
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	switch c.Phase {
	case PhaseMap:
		return c.AssignMapTask(reply)
	case PhaseReduce:
		return c.AssignReduceTask(reply)
	}

	return nil
}

func (c *Coordinator) CompleteTask(args *CompleteTaskArgs, reply *CompleteTaskReply) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	switch c.Phase {
	case PhaseMap:
		c.MapTasks[args.TaskID].Status = TaskStatusCompleted
	case PhaseReduce:
		c.ReduceTasks[args.TaskID].Status = TaskStatusCompleted
	}
	return nil
}

func (c *Coordinator) checkPhaseAndTaskStatusPeriodly() {
	_check := func() {
		c.Mu.Lock()
		defer c.Mu.Unlock()

		switch c.Phase {
		case PhaseMap:
			isAllCompleted := true
			for i := range c.MapTasks {
				task := &c.MapTasks[i]
				if task.ProcessingExpired() {
					task.Status = TaskStatusWaiting
					task.ProcessingDeadline = time.Time{}
				}
				if !task.IsCompleted() {
					isAllCompleted = false
				}
			}
			if isAllCompleted {
				c.Phase = PhaseReduce
			}
		case PhaseReduce:
			isAllCompleted := true
			for i := range c.ReduceTasks {
				task := &c.ReduceTasks[i]
				if task.ProcessingExpired() {
					task.Status = TaskStatusWaiting
					task.ProcessingDeadline = time.Time{}
				}
				if !task.IsCompleted() {
					isAllCompleted = false
				}
			}
			if isAllCompleted {
				c.Phase = PhaseDone
			}
		case PhaseDone:
			return
		}
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	go func() {
		for {
			select {
			case <-ticker.C:
				_check()
			}
		}
	}()
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	return c.Phase == PhaseDone
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {

	// Your code here.
	mapTasks := make([]Task, len(files))
	for i, file := range files {
		mapTasks[i] = Task{
			ID:        i,
			Type:      TaskTypeMap,
			FileNames: []string{file},
			Status:    TaskStatusWaiting,
		}
	}

	reduceTasks := make([]Task, nReduce)
	for i := 0; i < nReduce; i++ {
		reduceTasks[i] = Task{
			ID:     i,
			Type:   TaskTypeReduce,
			Status: TaskStatusWaiting,
		}
	}

	c := Coordinator{
		FilesCount:  len(files),
		Phase:       PhaseMap,
		MapTasks:    mapTasks,
		ReduceTasks: reduceTasks,
		ReduceN:     nReduce,
	}

	c.checkPhaseAndTaskStatusPeriodly()

	c.server(sockname)
	return &c
}
