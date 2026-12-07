package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"slices"
	"sync/atomic"
)

type Coordinator struct {
	Files       []*FileRegistry
	Workers     []*WorkerRegistry
	WorkerCount atomic.Uint32
}

type FileRegistry struct {
	FileName   string
	Processing bool
	Completed  bool
}

type WorkerRegistry struct {
	Id     string
	Status string
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) RequestJob(args *JobArgs, reply *JobReply) error {
	fileReg := c.GetFreeJob()
	reply.FileName = fileReg.FileName
	fileReg.Processing = true
	return nil
}

func (c *Coordinator) RegisterWorker(args *RegisterArgs, reply *RegisterReply) error {
	worker := &WorkerRegistry{
		Id:     args.Id,
		Status: "Live",
	}
	c.Workers = append(c.Workers, worker)
	reply.Success = true
	return nil
}

func (c *Coordinator) WorkerDone(args *DoneArgs, reply *DoneReply) error {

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
	ret := false

	// Your code here.

	return ret
}

func IntializeFileRegistries(files []string) []*FileRegistry {
	fileReg := []*FileRegistry{}
	for _, file := range files {
		fileHold := &FileRegistry{FileName: file}
		fileReg = append(fileReg, fileHold)
	}
	return fileReg
}

func (c *Coordinator) GetFreeJob() *FileRegistry {
	freeRegisterIdx := slices.IndexFunc(c.Files, func(f *FileRegistry) bool { return !f.Processing && !f.Completed })
	return c.Files[freeRegisterIdx]
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	fileRegister := IntializeFileRegistries(files)
	workerReg := []*WorkerRegistry{}

	c := Coordinator{Files: fileRegister, Workers: workerReg}
	// Your code here.

	c.server(sockname)
	return &c
}
