# Practice Week 3 — Concurrency in Go

## 1. Comparing counts

Command: `go run .`


![img.png](img.png)


## 2. Race detector

Command: `go run -race . -mode=racy`

![img_1.png](img_1.png)

## 3. Cancellation

Command: `go run . -mode=cancel`

![img_2.png](img_2.png)

## Explanation

The producer closes the jobs channel after sending the books.
The coordinator closes the results channel after all workers finish.
The mutex protects the shared counter when it is increased.
Workers can learn that the work is cancelled through ctx.Done().