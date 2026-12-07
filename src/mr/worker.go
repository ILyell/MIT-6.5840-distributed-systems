package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"plugin"
	"sort"
	"strings"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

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
var proccessing bool
var currentJob *JobReply
var workerId int

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname
	workerId = Register().Id
	for {
		if !proccessing {
			fmt.Print("Getting New Job \n")
			currentJob = RequestJob()
			proccessing = true
			fmt.Printf("Proccessing %v \n", currentJob)

			processJob(currentJob)
			fmt.Printf("Done Proccessing %v \n", currentJob)
			proccessing = false
			SendDone(currentJob)
			currentJob = nil
		}
		time.Sleep(10 * time.Second)
	}
	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

func SendDone(job *JobReply) *DoneReply {
	args := DoneArgs{}
	reply := DoneReply{}
	ok := call("Coordinator.RegisterWorker", args, &reply)
	if ok {
		fmt.Printf("Succcess?: %v", reply)
	} else {
		fmt.Printf("call failed!\n")
	}
	return &reply
}

func Register() *RegisterReply {
	args := RegisterArgs{}
	reply := RegisterReply{}

	ok := call("Coordinator.RegisterWorker", args, &reply)
	if ok {
		fmt.Printf("Succcess?: %v", reply.Success)
	} else {
		fmt.Printf("call failed!\n")
	}

	return &reply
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

func processJob(job *JobReply) {
	switch job.JobType {
	case JobMap:
		Map(job.FileName)
	case JobReduce:
	}
}

func Map(filename string) {

	mapf, _ := loadPlugin(os.Args[1])
	intermediate := []KeyValue{}
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}
	content, err := io.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}
	file.Close()
	kva := mapf(filename, string(content))
	intermediate = append(intermediate, kva...)
	sort.Sort(ByKey(intermediate))

	oname := fmt.Sprintf("mr-out-0-%s", filename)
	ofile, _ := os.Create(oname)
	defer ofile.Close()
	enc := json.NewEncoder(ofile)
	for _, kv := range intermediate {
		err = enc.Encode(&kv)
	}
}

func Reduce(key string, values []string) string {
	sort.Strings(values)
	return fmt.Sprintf("%d %s", len(values), strings.Join(values, ","))
}

func RequestJob() *JobReply {
	args := JobArgs{Limit: 1}
	reply := JobReply{}

	ok := call("Coordinator.RequestJob", args, &reply)
	if ok {
		fmt.Printf(reply.FileName)
	} else {
		fmt.Printf("call failed!\n")
	}

	return &reply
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

func loadPlugin(filename string) (func(string, string) []KeyValue, func(string, []string) string) {
	p, err := plugin.Open(filename)
	if err != nil {
		log.Fatalf("cannot load plugin %v", filename)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		log.Fatalf("cannot find Map in %v", filename)
	}
	mapf := xmapf.(func(string, string) []KeyValue)
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatalf("cannot find Reduce in %v", filename)
	}
	reducef := xreducef.(func(string, []string) string)

	return mapf, reducef
}
