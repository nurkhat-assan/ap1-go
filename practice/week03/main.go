package main

import (
	"context"
	"flag"
	"fmt"
	"runtime"
	"sync"
	"time"

	"batchapp/batch"
)

func countRacy(books []batch.Book, after int, workers int) int {
	total := 0

	var wg sync.WaitGroup

	size := (len(books) + workers - 1) / workers

	for start := 0; start < len(books); start += size {
		end := min(start+size, len(books))

		wg.Add(1)

		go func(part []batch.Book) {
			defer wg.Done()

			for _, book := range part {
				if book.Year > after {
					total++
				}
			}
		}(books[start:end])
	}

	wg.Wait()

	return total
}

func main() {
	mode := flag.String("mode", "all", "all | racy | cancel")
	flag.Parse()

	books := batch.Generate(1000)
	const after = 2000

	switch *mode {
	case "racy":
		fmt.Println("racy:", countRacy(books, after, 4))

	case "cancel":
		before := runtime.NumGoroutine()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		count, err := batch.CountChannels(ctx, books, after, 4)

		time.Sleep(10 * time.Millisecond)

		fmt.Println("counted before stop:", count <= 325)
		fmt.Println("error:", err)
		fmt.Println("all workers exited:", runtime.NumGoroutine() == before)

	default:
		sequential := batch.CountSequential(books, after)

		channels, err := batch.CountChannels(
			context.Background(),
			books,
			after,
			4,
		)

		mutex := batch.CountMutex(books, after, 4)

		fmt.Println("sequential:", sequential)
		fmt.Println("channels:  ", channels, err)
		fmt.Println("mutex:     ", mutex)
		fmt.Println("all equal: ", sequential == channels && channels == mutex)
	}
}
