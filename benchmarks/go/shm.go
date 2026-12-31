package main

import (
	"os"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// The places in the shared memory. The README explains them.
const (
	ready            = 0
	written          = 2
	stop             = 4
	delayCount       = 5
	gaps             = 6
	wantsDelays      = 7
	window           = 8
	pause            = 9
	wantsMissing     = 10
	lateSum          = 11
	lateMax          = 12
	bytesRead        = 16
	objectsRead      = 272
	differentObjects = 528
	firstObject      = 784
	delays           = 1024
	maxDelays        = 1 << 20
)

var shared []uint64

func openShared(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	b, err := syscall.Mmap(int(f.Fd()), 0, 8*(delays+maxDelays), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return err
	}
	shared = unsafe.Slice((*uint64)(unsafe.Pointer(&b[0])), delays+maxDelays)
	return nil
}

func get(place int) uint64        { return atomic.LoadUint64(&shared[place]) }
func set(place int, value uint64) { atomic.StoreUint64(&shared[place], value) }
func add(place int, value uint64) uint64 {
	return atomic.AddUint64(&shared[place], value)
}
func stopped() bool { return get(stop) != 0 }

// now is in nanoseconds since 1970, the same clock in both programs.
func now() uint64 { return uint64(time.Now().UnixNano()) }
