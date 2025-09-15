package main

import (
	"errors"
	"sync"
)

// Определяем ошибки
var (
	ErrPoolStopped = errors.New("pool is stopped")
	ErrQueueFull   = errors.New("queue is full")
)

// PoolImpl - реализация интерфейса Pool
type PoolImpl struct {
	workersCount int            // количество воркеров
	queueSize    int            // размер очереди (0 - без ограничений)
	taskQueue    chan func()    // канал для задач
	hook         func()         // хук, вызываемый после каждой задачи
	wg           sync.WaitGroup // для ожидания завершения всех задач
	stopOnce     sync.Once      // гарантируем однократный вызов Stop
	stopChan     chan struct{}  // канал для сигнала остановки
	mu           sync.RWMutex   // для thread-safe проверки состояния
	stopped      bool           // флаг остановки пула
}

// NewPool - конструктор пула
func NewPool(workersCount, queueSize int, hook func()) *PoolImpl {
	if workersCount <= 0 {
		workersCount = 1 // минимум 1 воркер
	}

	pool := &PoolImpl{
		workersCount: workersCount,
		queueSize:    queueSize,
		taskQueue:    make(chan func(), queueSize),
		hook:         hook,
		stopChan:     make(chan struct{}),
		stopped:      false,
	}

	// Запускаем воркеры
	pool.startWorkers()

	return pool
}

// startWorkers - запускает воркеры
func (p *PoolImpl) startWorkers() {
	p.wg.Add(p.workersCount)
	for i := 0; i < p.workersCount; i++ {
		go p.worker()
	}
}

// worker - обработчик задач
func (p *PoolImpl) worker() {
	defer p.wg.Done()

	for {
		select {
		case <-p.stopChan:
			// Получили сигнал остановки - выходим
			return

		case task, ok := <-p.taskQueue:
			if !ok {
				// Канал закрыт - выходим
				return
			}

			// Выполняем задачу
			if task != nil {
				task()
			}

			// Вызываем хук после выполнения задачи
			if p.hook != nil {
				p.hook()
			}
		}
	}
}

// Submit - добавляет задачу в пул
func (p *PoolImpl) Submit(task func()) error {
	p.mu.RLock()
	if p.stopped {
		p.mu.RUnlock()
		return ErrPoolStopped
	}
	p.mu.RUnlock()

	if task == nil {
		return errors.New("task cannot be nil")
	}

	select {
	case p.taskQueue <- task:
		// Задача успешно добавлена в очередь
		return nil
	default:
		// Очередь заполнена
		return ErrQueueFull
	}
}

// Stop - останавливает пул и ждет завершения задач
func (p *PoolImpl) Stop() error {
	var err error

	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		p.mu.Unlock()

		// Закрываем канал остановки (сигнал всем воркерам)
		close(p.stopChan)

		// Закрываем очередь задач
		close(p.taskQueue)

		// Ждем завершения всех воркеров
		p.wg.Wait()
	})

	return err
}

// Дополнительные методы для удобства тестирования

// QueueSize - возвращает текущий размер очереди
func (p *PoolImpl) QueueSize() int {
	return len(p.taskQueue)
}

// IsStopped - проверяет, остановлен ли пул
func (p *PoolImpl) IsStopped() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stopped
}
