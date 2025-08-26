package ringbuffer

import (
	"fmt"
	"sync"
)

type RingBuffer struct {
	start       int
	end         int
	data        []int
	currentData int
	mu          sync.Mutex
}

// Инициализация кольцевого буфер
func NewRingBuffer(size int) *RingBuffer {
	return &RingBuffer{start: 0,
		end:         0,
		data:        make([]int, size),
		currentData: 0,
		mu:          sync.Mutex{},
	}
}

// Размер буфера
func (rb *RingBuffer) Cap() int {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return cap(rb.data)
}

// Число актуальных элементов
func (rb *RingBuffer) Len() int {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.currentData
}

// Проверка на пустой буфер
func (rb *RingBuffer) isEmpty() bool {
	return rb.currentData == 0
}

// Проверка на полный буфер
func (rb *RingBuffer) isFull() bool {
	return rb.currentData == cap(rb.data)
}

// Запись нового элемента
func (rb *RingBuffer) Push(num int) error {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.isFull() {
		return fmt.Errorf("В буфере нет свободного места")
	}
	rb.data[rb.end] = num
	rb.end = (rb.end + 1) % cap(rb.data)
	rb.currentData++
	return nil
}

// Чтение одного элемента
func (rb *RingBuffer) Pop() (int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.isEmpty() {
		return 0, fmt.Errorf("В буфере нет новых элементов")
	}

	num := rb.popUnsafe()

	return num, nil
}

func (rb *RingBuffer) popUnsafe() int {
	num := rb.data[rb.start]
	rb.start = (rb.start + 1) % cap(rb.data)
	rb.currentData--
	return num
}

func (rb *RingBuffer) PopAll() ([]int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.isEmpty() {
		return nil, fmt.Errorf("В буфере нет новых элементов")
	}
	arr := make([]int, rb.currentData)
	for i := 0; rb.currentData != 0; i++ {
		arr[i] = rb.popUnsafe()
	}
	return arr, nil
}

// Просмотр всех элементов буфера без ивзлечения
func (rb *RingBuffer) ViewElements() ([]int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.isEmpty() {
		return nil, fmt.Errorf("Буфер пуст")
	}

	arr := make([]int, rb.currentData)

	if rb.start < rb.end {
		copy(arr, rb.data[rb.start:rb.end])
	} else {
		n := copy(arr, rb.data[rb.start:])
		copy(arr[n:], rb.data[:rb.end])
	}
	return arr, nil
}
