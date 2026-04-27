package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Broker управляет набором очередей и ожидающими запросами
type Broker struct {
	mu     sync.Mutex
	queues map[string][]string      // Сообщения в очередях
	wait   map[string][]chan string // Очередь каналов для ожидающих GET-запросов
}

func NewBroker() *Broker {
	return &Broker{
		queues: make(map[string][]string),
		wait:   make(map[string][]chan string),
	}
}

func (b *Broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	queueName := r.URL.Path[1:]
	if queueName == "" {
		http.NotFound(w, r)
		return
	}

	switch r.Method {
	case http.MethodPut:
		b.handlePut(queueName, w, r)
	case http.MethodGet:
		b.handleGet(queueName, w, r)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (b *Broker) handlePut(name string, w http.ResponseWriter, r *http.Request) {
	message := r.URL.Query().Get("v")
	if message == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	b.mu.Lock()
	// Если есть кто-то, кто ждет сообщение, отдаем сразу первому в очереди
	if waiters, ok := b.wait[name]; ok && len(waiters) > 0 {
		ch := waiters[0]
		b.wait[name] = waiters[1:]
		b.mu.Unlock()

		ch <- message // Разблокируем GET запрос
		w.WriteHeader(http.StatusOK)
		return
	}

	// Иначе просто кладем в очередь (FIFO)
	b.queues[name] = append(b.queues[name], message)
	b.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (b *Broker) handleGet(name string, w http.ResponseWriter, r *http.Request) {
	timeoutStr := r.URL.Query().Get("timeout")
	timeout := 0
	if timeoutStr != "" {
		if t, err := strconv.Atoi(timeoutStr); err == nil {
			timeout = t
		}
	}

	b.mu.Lock()
	// Если в очереди есть сообщения, отдаем сразу
	if messages, ok := b.queues[name]; ok && len(messages) > 0 {
		msg := messages[0]
		b.queues[name] = messages[1:]
		b.mu.Unlock()
		fmt.Fprint(w, msg)
		return
	}

	// Если сообщений нет и таймаут не задан (или 0)
	if timeout <= 0 {
		b.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	// Иначе создаем канал ожидания и добавляем его в список
	ch := make(chan string)
	b.wait[name] = append(b.wait[name], ch)
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
	defer cancel()

	select {
	case msg := <-ch:
		// Сообщение пришло вовремя
		fmt.Fprint(w, msg)
	case <-ctx.Done():
		// Вышли по таймауту или клиент разорвал соединение
		b.mu.Lock()
		// Удаляем наш канал из списка ожидающих, чтобы сообщение не ушло "в никуда"
		waiters := b.wait[name]
		for i, waiter := range waiters {
			if waiter == ch {
				b.wait[name] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
	}
}

func main() {
	port := flag.Int("port", 8080, "port to listen on")
	flag.Parse()

	broker := NewBroker()
	addr := fmt.Sprintf(":%d", *port)
	fmt.Printf("Starting broker on %s...\n", addr)

	if err := http.ListenAndServe(addr, broker); err != nil {
		fmt.Printf("Server failed: %s\n", err)
	}
}
