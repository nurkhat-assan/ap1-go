package main

import (
	"flag"
	"fmt"
	"sync"
	"time"
)

// B1
func taskB1() {
	fmt.Println("Without WaitGroup:")

	for i := 1; i <= 5; i++ {
		go func(number int) {
			fmt.Println("hello", number)
		}(i)
	}

	time.Sleep(100 * time.Millisecond)

	fmt.Println("\nWith WaitGroup:")

	var wg sync.WaitGroup

	for i := 1; i <= 5; i++ {
		wg.Add(1)

		go func(number int) {
			defer wg.Done()
			fmt.Println("hello", number)
		}(i)
	}

	wg.Wait()

	fmt.Println("All goroutines finished.")
	fmt.Println("WaitGroup makes sure all five finish before continuing.")
}

// B2
func taskB2() {
	ch := make(chan int, 2)

	ch <- 10
	ch <- 20

	close(ch)

	for value := range ch {
		fmt.Print(value, " ")
	}

	value, ok := <-ch

	fmt.Println(value, ok)
}

// B3
func taskB3() {
	fmt.Println("Solution 1: buffered channel")

	ch1 := make(chan string, 1)
	ch1 <- "ping"

	fmt.Println(<-ch1)

	fmt.Println("Solution 2: another goroutine")

	ch2 := make(chan string)

	go func() {
		ch2 <- "ping"
	}()

	fmt.Println(<-ch2)
}

// B4
func squares(nums []int) []int {
	result := make([]int, len(nums))

	var wg sync.WaitGroup

	for i, number := range nums {
		wg.Add(1)

		go func(index int, value int) {
			defer wg.Done()

			result[index] = value * value
		}(i, number)
	}

	wg.Wait()

	return result
}

func taskB4() {
	nums := []int{1, 2, 3, 4, 5}

	fmt.Println("Numbers:", nums)
	fmt.Println("Squares:", squares(nums))
}

func main() {
	task := flag.String("task", "b1", "b1 | b2 | b3 | b4")
	flag.Parse()

	switch *task {
	case "b1":
		taskB1()
	case "b2":
		taskB2()
	case "b3":
		taskB3()
	case "b4":
		taskB4()
	default:
		fmt.Println("Choose b1, b2, b3 or b4.")
	}
}
