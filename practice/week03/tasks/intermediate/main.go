package main

import (
	"errors"
	"flag"
	"fmt"
	"sort"
	"sync"
	"time"

	"batchapp/batch"
)

// I1
func taskI1() {
	jobs := make(chan int, 1)

	for i := 1; i <= 3; i++ {
		select {
		case jobs <- i:
			fmt.Println("queued", i)

		default:
			fmt.Println("full", i)
		}
	}
}

// I2
func firstOrTimeout(
	ch <-chan string,
	d time.Duration,
) (string, error) {
	select {
	case value := <-ch:
		return value, nil

	case <-time.After(d):
		return "", errors.New("timeout")
	}
}

func taskI2() {
	ch := make(chan string)

	go func() {
		time.Sleep(100 * time.Millisecond)
		ch <- "hello"
	}()

	value, err := firstOrTimeout(ch, 500*time.Millisecond)

	fmt.Println("Value:", value)
	fmt.Println("Error:", err)

	empty := make(chan string)

	value, err = firstOrTimeout(empty, 200*time.Millisecond)

	fmt.Println("Value:", value)
	fmt.Println("Error:", err)
}

// I3
func taskI3Racy() {
	books := batch.Generate(1000)

	titles := []string{}

	var wg sync.WaitGroup

	for _, book := range books {
		wg.Add(1)

		go func(title string) {
			defer wg.Done()

			titles = append(titles, title)
		}(book.Title)
	}

	wg.Wait()

	fmt.Println("Number of titles:", len(titles))
}

// I3
func taskI3Fixed() {
	books := batch.Generate(1000)

	titles := []string{}

	var wg sync.WaitGroup
	var mu sync.Mutex

	for _, book := range books {
		wg.Add(1)

		go func(title string) {
			defer wg.Done()

			mu.Lock()
			titles = append(titles, title)
			mu.Unlock()
		}(book.Title)
	}

	wg.Wait()

	fmt.Println("Number of titles:", len(titles))
	fmt.Println("The mutex protects the shared slice.")
}

// I4
func countByYear(books []batch.Book, workers int) map[int]int {
	jobs := make(chan batch.Book)
	results := make(chan int)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for book := range jobs {
				if book.Year > 2000 {
					results <- book.Year
				}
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

	counts := make(map[int]int)

	for year := range results {
		counts[year]++
	}

	return counts
}

func taskI4() {
	books := batch.Generate(1000)

	counts := countByYear(books, 4)

	years := make([]int, 0, len(counts))

	for year := range counts {
		years = append(years, year)
	}

	sort.Ints(years)

	for _, year := range years {
		fmt.Println(year, ":", counts[year])
	}

	fmt.Println("Only the main goroutine writes to the map.")
}

func main() {
	task := flag.String(
		"task",
		"i1",
		"i1 | i2 | i3-racy | i3-fixed | i4",
	)

	flag.Parse()

	switch *task {
	case "i1":
		taskI1()
	case "i2":
		taskI2()
	case "i3-racy":
		taskI3Racy()
	case "i3-fixed":
		taskI3Fixed()
	case "i4":
		taskI4()
	default:
		fmt.Println("Choose i1, i2, i3-racy, i3-fixed or i4.")
	}
}
