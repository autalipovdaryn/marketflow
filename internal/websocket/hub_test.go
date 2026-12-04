package websocket

import (
	"sync"
	"testing"
)

// Название теста	Что проверяем
// TestHub_InitialCount	Новый Hub содержит 0 клиентов
func TestHub_InitialCount(t *testing.T) {
	hub := NewHub()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

// TestHub_Register	Регистрация увеличивает Count
func TestHub_Register(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}
}

// TestHub_Unregister	Удаление уменьшает Count
func TestHub_Unregister(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)
	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Unregister(client2)

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

// TestHub_DuplicateRegister	Повторная регистрация не создаёт дубликат
func TestHub_DuplicateRegister(t *testing.T) {
	hub := NewHub()

	client := &Client{}

	hub.Register(client)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Register(client)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}
}

// TestHub_DuplicateUnregister	Повторное удаление безопасно
func TestHub_DuplicateUnregister(t *testing.T) {
	hub := NewHub()

	client1 := &Client{}
	client2 := &Client{}

	hub.Register(client1)
	hub.Register(client2)

	if count := hub.Count(); count != 2 {
		t.Fatalf("got count: %d; want: %d", count, 2)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}

	hub.Unregister(client1)

	if count := hub.Count(); count != 1 {
		t.Fatalf("got count: %d; want: %d", count, 1)
	}
}

// TestHub_ConcurrentRegister	Параллельная регистрация клиентов
func TestHub_ConcurrentRegister(t *testing.T) {
	hub := NewHub()
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			client := &Client{}
			hub.Register(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			client := &Client{}
			hub.Register(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			hub.Count()
		}
	}()

	wg.Wait()

	if count := hub.Count(); count != 20 {
		t.Fatalf("got count: %d; want: %d", count, 20)
	}
}

// TestHub_ConcurrentUnregister	Параллельное удаление клиентов
func TestHub_ConcurrentUnregister(t *testing.T) {
	hub := NewHub()

	wg := sync.WaitGroup{}

	clients := make([]*Client, 20)

	for i := range clients {
		clients[i] = &Client{}
		hub.Register(clients[i])
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, client := range clients[:10] {
			hub.Unregister(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, client := range clients[10:] {
			hub.Unregister(client)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 10 {
			hub.Count()
		}
	}()

	wg.Wait()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}

// TestHub_ConcurrentAccess	Одновременные Register, Unregister и Count
func TestHub_ConcurrentAccess(t *testing.T) {
	hub := NewHub()

	var wg sync.WaitGroup

	for range 3 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range 100 {
				client := &Client{}

				hub.Register(client)
				hub.Count()
				hub.Unregister(client)
			}
		}()
	}

	wg.Wait()

	if count := hub.Count(); count != 0 {
		t.Fatalf("got count: %d; want: %d", count, 0)
	}
}
