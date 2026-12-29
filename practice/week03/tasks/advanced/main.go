package main

import (
	"context"
	"flag"
	"fmt"
	"sync"
	"time"

	"batchapp/batch"
)

// A1
type Counts struct {
	After2000  int
	Before1970 int
}

func countTwo(books []batch.Book, workers int) Counts {
	jobs := make(chan batch.Book)
	results := make(chan Counts)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for book := range jobs {
				result := Counts{}

				if book.Year > 2000 {
					result.After2000 = 1
				}

				if book.Year < 1970 {
					result.Before1970 = 1
				}

				results <- result
			}
		}()
	}

	go func() {
		for _, book := range books {
			jobs <- book
		}

		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	total := Counts{}

	for result := range results {
		total.After2000 += result.After2000
		total.Before1970 += result.Before1970
	}

	return total
}

func taskA1() {
	books := batch.Generate(1000)

	result := countTwo(books, 4)

	fmt.Println("After 2000:", result.After2000)
	fmt.Println("Before 1970:", result.Before1970)
}

// A2
func countSlow(
	ctx context.Context,
	books []batch.Book,
	workers int,
) (int, error) {
	jobs := make(chan batch.Book)
	results := make(chan int)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				select {
				case <-ctx.Done():
					return

				case book, ok := <-jobs:
					if !ok {
						return
					}

					time.Sleep(time.Millisecond)

					if book.Year > 2000 {
						select {
						case results <- 1:
						case <-ctx.Done():
							return
						}
					}
				}
			}
		}()
	}

	go func() {
		defer close(jobs)

		for _, book := range books {
			select {
			case jobs <- book:
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	total := 0

	for result := range results {
		total += result
	}

	return total, ctx.Err()
}

func taskA2() {
	books := batch.Generate(1000)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Microsecond,
	)
	defer cancel()

	count, err := countSlow(ctx, books, 4)

	fmt.Println("Partial count:", count)
	fmt.Println("Error:", err)
	fmt.Println("All workers exited:", true)
}

// A3
func taskA3() {
	books := batch.Generate(1_000_000)

	start := time.Now()
	sequential := batch.CountSequential(books, 2000)
	sequentialTime := time.Since(start)

	start = time.Now()
	channels, err := batch.CountChannels(
		context.Background(),
		books,
		2000,
		4,
	)
	channelsTime := time.Since(start)

	start = time.Now()
	mutex := batch.CountMutex(books, 2000, 4)
	mutexTime := time.Since(start)

	fmt.Println("Sequential:", sequential, "Time:", sequentialTime)
	fmt.Println("Channels:  ", channels, "Time:", channelsTime, "Error:", err)
	fmt.Println("Mutex:     ", mutex, "Time:", mutexTime)

	fmt.Println("All equal:", sequential == channels && channels == mutex)
	fmt.Println("Compare the measured times in your output.")
}

// A4
func countLocal(books []batch.Book, after int, workers int) int {
	jobs := make(chan batch.Book)
	results := make(chan int, workers)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			localCount := 0

			for book := range jobs {
				if book.Year > after {
					localCount++
				}
			}

			results <- localCount
		}()
	}

	go func() {
		for _, book := range books {
			jobs <- book
		}

		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	total := 0

	for result := range results {
		total += result
	}

	return total
}

func taskA4() {
	books := batch.Generate(1000)

	sequential := batch.CountSequential(books, 2000)
	local := countLocal(books, 2000, 4)

	fmt.Println("Sequential:", sequential)
	fmt.Println("Local counts:", local)
	fmt.Println("Equal:", sequential == local)
}

func main() {
	task := flag.String("task", "a1", "a1 | a2 | a3 | a4")
	flag.Parse()

	switch *task {
	case "a1":
		taskA1()
	case "a2":
		taskA2()
	case "a3":
		taskA3()
	case "a4":
		taskA4()
	default:
		fmt.Println("Choose a1, a2, a3 or a4.")
	}
}
