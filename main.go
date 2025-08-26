package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"pipeline/pipeline"
	"pipeline/ringbuffer"
	"time"
)

const (
	size       int           = 6
	timeTicker time.Duration = 5
)

func addElement(input <-chan int, rb *ringbuffer.RingBuffer, ctx context.Context) {

	for {
		select {
		case <-ctx.Done():
			return
		case data := <-input:
			if err := rb.Push(data); err != nil {
				log.Println("Ошибка: ", err)
			}
		}
	}

}

func getDataBuffer(rb *ringbuffer.RingBuffer, ctx context.Context) <-chan []int {
	out := make(chan []int)
	ticker := time.NewTicker(timeTicker * time.Second)

	go func() {
		defer func() {
			ticker.Stop()
			close(out)
		}()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				data, err := rb.PopAll()
				if err != nil {
					log.Println(err)
					continue
				}
				select {
				case <-ctx.Done():
					return
				case out <- data:
				}

			}
		}
	}()

	return out
}

// Потребитель (ввывод данных)
func consumer(ch <-chan []int) {
	for batch := range ch {
		for _, v := range batch {
			fmt.Printf("Получены данные: %d\n", v)
		}
	}
	fmt.Println("___Работа завершена___")
}

func main() {

	ctx, cancle := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancle()

	buffer := ringbuffer.NewRingBuffer(size)

	go addElement(pipeline.NewPipeline(ctx), buffer, ctx)

	consumer(getDataBuffer(buffer, ctx))

}
