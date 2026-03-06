package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alanJames00/blueberry-db-test-suite/internal/driver"
)

func main() {
	// 1. configuration flags
	addr := flag.String("addr", "localhost:6379", "Target DB address")
	concurrency := flag.Int("c", 50, "Number of concurrent workers")
	duration := flag.Duration("d", 10*time.Second, "Duration of the stress test")
	flag.Parse()

	fmt.Printf("Starting Stress Test: %s\n", *addr)
	fmt.Printf("Workers: %d | Duration: %v\n\n", *concurrency, *duration)

	var (
		opsDone uint64
		wg      sync.WaitGroup
		stop    = make(chan struct{})
	)

	// 2. Spawn worker pool
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// each worker maintains its own persistent connections
			client, err := driver.NewClient(*addr)
			if err != nil {
				log.Printf("Worker %d failed to connect: %v", id, err)
				return
			}
			defer client.Close()

			for {
				select {
				case <-stop:
					return
				default:
					// Execute a standard Write/Read cycle
					err := client.Send("SET", fmt.Sprintf("key-%d", id), "value")
					if err == nil {
						atomic.AddUint64(&opsDone, 1)
					}
				}
			}

		}(i)
	}

	// 3. timer and interrupt handlers
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)

	startTime := time.Now()
	select {
	case <-time.After(*duration):
		fmt.Printf("\nTime limit reached.")
	case <-sigChan:
		fmt.Printf("\nTest interrupted.")
	}

	close(stop) // signal all workers to exit
	wg.Wait()

	elaped := time.Since(startTime)
	finalOps := atomic.LoadUint64(&opsDone)

	// Print the report
	printReport(finalOps, elaped)

}

func printReport(ops uint64, elapsed time.Duration) {
	opsPerSec := float64(ops) / elapsed.Seconds()
	fmt.Printf("\n--- Results ---\n")
	fmt.Printf("Total Operations: %d\n", ops)
	fmt.Printf("Elapsed Time:     %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Throughput:       %.2f ops/sec\n", opsPerSec)
}
