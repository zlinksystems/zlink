package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

const (
	createNoWindow    = 0x08000000
	detachedProcess   = 0x00000008
	suspendAndResume  = 0x0800
	lockExclusive     = 0x2
	ctrlC, ctrlBreak  = 0, 1
	interruptVariable = "LOCATION_TEST_INTERRUPT"
)

var (
	kernel32                 = syscall.NewLazyDLL("kernel32.dll")
	attachConsole            = kernel32.NewProc("AttachConsole")
	setConsoleCtrlHandler    = kernel32.NewProc("SetConsoleCtrlHandler")
	getConsoleProcessList    = kernel32.NewProc("GetConsoleProcessList")
	generateConsoleCtrlEvent = kernel32.NewProc("GenerateConsoleCtrlEvent")
	lockFileEx               = kernel32.NewProc("LockFileEx")

	ntdll            = syscall.NewLazyDLL("ntdll.dll")
	ntSuspendProcess = ntdll.NewProc("NtSuspendProcess")
	ntResumeProcess  = ntdll.NewProc("NtResumeProcess")
)

// A process that ignores Ctrl+C passes this on to every process it starts, and a shell may have started
// the test so. The servers and the process that presses the key start from the normal state.
func init() {
	if ok, _, err := setConsoleCtrlHandler.Call(0, 0); ok == 0 {
		panic(fmt.Errorf("SetConsoleCtrlHandler: %w", err))
	}
}

// isolate gives a server a console of its own, without a window. Nothing else is in that console, so
// Ctrl+C reaches the server alone.
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: createNoWindow}
}

// interrupt presses Ctrl+C, or Ctrl+Break for SIGTERM, in the console of the server. Only a process in
// that console can do so. The test must stay in its own, so it starts itself once more for this.
func interrupt(process *os.Process, signal os.Signal) error {
	event := ctrlC
	if signal == syscall.SIGTERM {
		event = ctrlBreak
	}
	helper := exec.Command(os.Args[0])
	helper.Env = append(os.Environ(), fmt.Sprintf("%s=%d:%d", interruptVariable, process.Pid, event))
	helper.SysProcAttr = &syscall.SysProcAttr{CreationFlags: detachedProcess}
	if output, err := helper.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, output)
	}
	return nil
}

// runHelper is the process that interrupt starts. It reports whether this process is one.
func runHelper() bool {
	target, found := os.LookupEnv(interruptVariable)
	if !found {
		return false
	}
	if err := pressKey(target); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return true
}

func pressKey(target string) error {
	pid, event, _ := strings.Cut(target, ":")
	server, err := strconv.ParseUint(pid, 10, 32)
	if err != nil {
		return err
	}
	key, err := strconv.ParseUint(event, 10, 32)
	if err != nil {
		return err
	}
	if ok, _, err := attachConsole.Call(uintptr(server)); ok == 0 {
		return fmt.Errorf("AttachConsole: %w", err)
	}
	// The key reaches everyone in the console: be sure that this is the server and this process.
	var members [8]uint32
	count, _, _ := getConsoleProcessList.Call(uintptr(unsafe.Pointer(&members[0])), uintptr(len(members)))
	self := uint32(os.Getpid())
	if count != 2 || members[0]+members[1] != self+uint32(server) || (members[0] != self && members[1] != self) {
		return fmt.Errorf("the console has %d processes: %v", count, members)
	}
	// Attaching to the console has removed the handler of the Go runtime, and without one this process ends.
	received := make(chan struct{}, 1)
	handler := syscall.NewCallback(func(uintptr) uintptr {
		received <- struct{}{}
		return 1
	})
	if ok, _, err := setConsoleCtrlHandler.Call(handler, 1); ok == 0 {
		return fmt.Errorf("SetConsoleCtrlHandler: %w", err)
	}
	if ok, _, err := generateConsoleCtrlEvent.Call(uintptr(key), 0); ok == 0 {
		return fmt.Errorf("GenerateConsoleCtrlEvent: %w", err)
	}
	select {
	case <-received:
		return nil
	case <-time.After(10 * time.Second):
		return errors.New("the key did not arrive")
	}
}

// freeze stops every thread of the server, or lets them go on.
func freeze(process *os.Process, frozen bool) error {
	handle, err := syscall.OpenProcess(suspendAndResume, false, uint32(process.Pid))
	if err != nil {
		return err
	}
	defer syscall.CloseHandle(handle)
	call := ntResumeProcess
	if frozen {
		call = ntSuspendProcess
	}
	if status, _, _ := call.Call(uintptr(handle)); status != 0 {
		return fmt.Errorf("%s: %#x", call.Name, status)
	}
	return nil
}

// breakWrites makes every later write of the server to its log fail.
func breakWrites(t *testing.T, _ *server, data string) {
	t.Helper()
	logs, err := filepath.Glob(filepath.Join(data, "etcd", "member", "wal", "*.wal"))
	if err != nil || len(logs) == 0 {
		t.Fatalf("%v, %v", logs, err)
	}
	for _, path := range logs {
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { file.Close() })
		// A locked range cannot be written by another process. etcd holds a lock on the first byte.
		if ok, _, err := lockFileEx.Call(file.Fd(), lockExclusive, 0, math.MaxUint32-1, 0,
			uintptr(unsafe.Pointer(&syscall.Overlapped{Offset: 1}))); ok == 0 {
			t.Fatalf("LockFileEx: %v", err)
		}
	}
}
