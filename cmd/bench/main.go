package main

import (
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/x4D40/quill/internal/storage"
	"github.com/x4D40/quill/internal/syncx"
)

func main() {
	runtime.GOMAXPROCS(runtime.NumCPU())

	dir := "./data"
	_ = os.RemoveAll(dir)
	_ = os.MkdirAll(dir, 0755)

	cfg := storage.WriterConfig{
		Dir:            dir,
		MaxSegmentSize: 1 << 30, // 1GB

		FlushInterval: 100 * time.Millisecond,
		MaxBatchBytes: 4 << 20, // 2MB

		RingSize: 1 << 20, // ~1M entries
	}

	writer, err := storage.NewWriter(cfg)
	if err != nil {
		panic(err)
	}
	defer writer.Close()

	numProducers := runtime.NumCPU()*4
	messageSize := 1024
	duration := 45 * time.Second
	inflight := 256

	topic := []byte("topic")
	payload := make([]byte, messageSize)
	rand.Read(payload)

	var acked uint64
	stop := make(chan struct{})
	var wg sync.WaitGroup

	start := time.Now()

	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			futures := make([]*syncx.Future[storage.RecordID], 0, inflight)

			for {
				select {
				case <-stop:
					return
				default:
				}

				for len(futures) < inflight {
					f := writer.Write(topic, payload)
					futures = append(futures, f)
				}

				f := futures[0]
				futures = futures[1:]

				if _, err := f.Await(); err == nil {
					atomic.AddUint64(&acked, 1)
				}
			}
		}()
	}

	ticker := time.NewTicker(time.Second)
	go func() {
		var last uint64
		for range ticker.C {
			now := atomic.LoadUint64(&acked)
			delta := now - last
			last = now

			mb := float64(delta*uint64(messageSize)) / (1024 * 1024)
			fmt.Printf("ACKed: %d | %.1f MB/s\n", now, mb)
		}
	}()

	time.Sleep(duration)
	close(stop)
	wg.Wait()
	ticker.Stop()

	elapsed := time.Since(start)
	total := atomic.LoadUint64(&acked)

	fmt.Printf("\n==== RESULTS ====\n")
	fmt.Printf("Total ACKed: %d\n", total)
	fmt.Printf("Elapsed: %v\n", elapsed)
	fmt.Printf("Avg Throughput: %.1f MB/s\n",
		float64(total*uint64(messageSize))/(elapsed.Seconds()*1024*1024),
	)
}