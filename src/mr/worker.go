package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.
	for {
		reply := RequestTask()
		if reply == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		switch reply.Type {
		case TaskTypeMap:
			mapTask := MapTask{
				MapID:     reply.TaskID,
				FileNames: reply.FileNames,
				ReduceN:   reply.ReduceN,
				MapF:      mapf,
			}
			mapTask.Handle()
		case TaskTypeReduce:
			reduceTask := ReduceTask{
				ReduceID:  reply.TaskID,
				TaskCount: reply.MapTaskCount,
				ReduceF:   reducef,
			}
			reduceTask.Handle()
		default:
			time.Sleep(1 * time.Second)
			continue
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
}

type MapTask struct {
	MapID     int
	FileNames []string
	ReduceN   int
	MapF      func(string, string) []KeyValue
}

func (task *MapTask) Handle() {
	if len(task.FileNames) == 0 {
		return
	}

	reduceKVArr := make([][]KeyValue, task.ReduceN)
	for _, filename := range task.FileNames {
		file, err := os.Open(filename)
		if err != nil {
			log.Fatalf("cannot open %v", filename)
		}
		content, err := io.ReadAll(file)
		if err != nil {
			log.Fatalf("cannot read %v", filename)
		}
		file.Close()
		kva := task.MapF(filename, string(content))

		for _, kv := range kva {
			id := ihash(kv.Key) % task.ReduceN
			reduceKVArr[id] = append(reduceKVArr[id], kv)
		}
	}

	for reduceID, reduceKV := range reduceKVArr {
		fileName := fmt.Sprintf("mr-%v-%v", task.MapID, reduceID)

		file, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			log.Fatal(err)
		}
		tmpName := file.Name()

		enc := json.NewEncoder(file)
		for _, kv := range reduceKV {
			if err := enc.Encode(&kv); err != nil {
				file.Close()
				os.Remove(tmpName)
				log.Fatal(err)
			}
		}

		if err := file.Close(); err != nil {
			os.Remove(tmpName)
			log.Fatal(err)
		}

		if err := os.Rename(tmpName, fileName); err != nil {
			os.Remove(tmpName)
			log.Fatal(err)
		}
	}

	CompleteTask(task.MapID)
}

type ReduceTask struct {
	ReduceID  int
	TaskCount int
	ReduceF   func(string, []string) string
}

func (task *ReduceTask) Handle() {
	var kva []KeyValue
	for taskID := 0; taskID < task.TaskCount; taskID++ {
		fileName := fmt.Sprintf("mr-%v-%v", taskID, task.ReduceID)

		file, err := os.Open(fileName)
		if err != nil {
			log.Fatal(err)
		}

		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			err := dec.Decode(&kv)
			if err == io.EOF {
				break
			}
			if err != nil {
				log.Fatal(err)
			}
			kva = append(kva, kv)
		}
	}

	sort.Sort(ByKey(kva))

	oname := fmt.Sprintf("mr-out-%v", task.ReduceID)
	ofile, _ := os.Create(oname)
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := task.ReduceF(kva[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(ofile, "%v %v\n", kva[i].Key, output)

		i = j
	}
	ofile.Close()

	CompleteTask(task.ReduceID)
}

func RequestTask() *RequestTaskReply {
	args := RequestTaskArgs{}
	reply := RequestTaskReply{}
	ok := call("Coordinator.RequestTask", &args, &reply)
	if ok {
		return &reply
	} else {
		fmt.Printf("call failed!\n")
		return nil
	}
}

func CompleteTask(taskID int) *CompleteTaskReply {
	args := CompleteTaskArgs{
		TaskID: taskID,
	}
	reply := CompleteTaskReply{}
	ok := call("Coordinator.CompleteTask", &args, &reply)
	if ok {
		return &reply
	} else {
		fmt.Printf("call failed!\n")
		return nil
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
