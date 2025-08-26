package pipeline

import (
	"bufio"
	"context"
	"log"
	"os"
	"strconv"
	"strings"
)

// Ожидание ввода числа
func inputData(ctx context.Context) <-chan int {
	out := make(chan int)
	reader := bufio.NewReader(os.Stdin)

	go func() {
		defer close(out)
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
				default:
					out <- num
				}

			}
		}
	}()
	return out
}

// Фильтрация отрицательных чисел
func filterNegativeNum(input <-chan int, ctx context.Context) <-chan int {
	out := make(chan int)

	go func() {
		defer close(out)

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
					default:
						out <- num
					}
				} else {
					log.Println("Ошибка: Введено отрицательное число")
				}
			}
		}
	}()

	return out
}

// Фильтрация чисел не кратных 3, исключая также 0
func filterNoMultiThree(input <-chan int, ctx context.Context) <-chan int {
	out := make(chan int)

	go func() {
		defer close(out)

		for {
			select {
			case <-ctx.Done():
				return
			case num, ok := <-input:
				if !ok {
					return
				}

				if num == 0 || num%3 != 0 {
					log.Println("Ошибка: Введено число не кратно 3 или 0")
					continue
				}

				select {
				case <-ctx.Done():
					return
				default:
					out <- num
				}

			}
		}
	}()

	return out
}

func NewPipeline(ctx context.Context) <-chan int {
	in := inputData(ctx)
	noNeg := filterNegativeNum(in, ctx)
	result := filterNoMultiThree(noNeg, ctx)
	return result
}
