package cache

import (
    "log"
    "sync"

    "wb_L0/internal/models"
)

type Cache struct {
    mu    sync.RWMutex
    items map[string]models.Order 
}

func New() *Cache {
    return &Cache{
        items: make(map[string]models.Order),
    }
}

func (c *Cache) Set(order models.Order) {
    c.mu.Lock() 
    defer c.mu.Unlock()
    c.items[order.OrderUID] = order
    log.Printf("Заказ %s сохранен в кэше", order.OrderUID)
}

func (c *Cache) Get(uid string) (models.Order, bool) {
    c.mu.RLock() 
    defer c.mu.RUnlock()
    order, found := c.items[uid]
    return order, found
}

func (c *Cache) Restore(orders map[string]models.Order) {
    c.mu.Lock() 
    defer c.mu.Unlock()
    c.items = orders
    log.Printf("Кэш восстановлен с %d заказами", len(c.items))
}