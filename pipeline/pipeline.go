package pipeline

import (
	"bufio"
	"context"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Ожидание ввода числа
func inputData(ctx context.Context, wg *sync.WaitGroup) <-chan int {
	out := make(chan int)
	reader := bufio.NewReader(os.Stdin)

	wg.Add(1)
	go func() {
		log.Println("Стадия: Ввод данных начата")
		defer func() {
			log.Println("Стадия: Ввод данных завершена")
			close(out)
			wg.Done()
		}()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				input, err := reader.ReadString('\n')
				if err != nil {
					log.Printf("Ошибка: Невозможно записать в терминал (%v)", err)
					return
				}

				num, err := strconv.Atoi(strings.TrimSpace(input))
				if err != nil {
					log.Println("Ошибка: Введено не целое число")
					continue
				}

				select {
				case <-ctx.Done():
					return
				case out <- num:
					log.Printf("Введено число: %d\n", num)

				}

			}
		}
	}()
	return out
}

// Фильтрация отрицательных чисел
func filterNegativeNum(input <-chan int, ctx context.Context, wg *sync.WaitGroup) <-chan int {
	out := make(chan int)

	wg.Add(1)
	go func() {
		log.Println("Стадия: Фильтрация отрицательных чисел начата")
		defer func() {
			log.Println("Стадия: Фильтрация отрицательных чисел завершена")
			close(out)
			wg.Done()
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case num, ok := <-input:
				if !ok {
					return
				}

				if num >= 0 {
					select {
					case <-ctx.Done():
						return
					case out <- num:
						log.Printf("Пропущено положительное число: %d\n", num)
					}
				} else {
					log.Printf("Отфильтровано отрицательное число: %d\n", num)
				}
			}
		}
	}()

	return out
}

// Фильтрация чисел не кратных 3 (и 0)
func filterNoMultiThree(input <-chan int, ctx context.Context, wg *sync.WaitGroup) <-chan int {
	out := make(chan int)

	wg.Add(1)
	go func() {
		log.Println("Стадия: Фильтрация чисел, не кратных 3, начата")
		defer func() {
			log.Println("Стадия: Фильтрация чисел, не кратных 3, завершена")
			close(out)
			wg.Done()
		}()

		for {
			select {
			case <-ctx.Done():
				return
			case num, ok := <-input:
				if !ok {
					return
				}

				if num == 0 || num%3 != 0 {
					log.Printf("Отфильтровано число: %d\n", num)
					continue
				}

				select {
				case <-ctx.Done():
					return
				case out <- num:
					log.Printf("Пропущено число кратное 3: %d", num)
				}

			}

		}
	}()

	return out
}

func NewPipeline(ctx context.Context, wg *sync.WaitGroup) <-chan int {
	in := inputData(ctx, wg)
	noNeg := filterNegativeNum(in, ctx, wg)
	result := filterNoMultiThree(noNeg, ctx, wg)
	return result
}
