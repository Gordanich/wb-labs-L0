package main

import (
    "context"
    "encoding/json"
    "log"
    "net/http"
    "os"

    "github.com/gorilla/mux"
    "github.com/joho/godotenv"
	"wb_L0/internal/cache"
    "wb_L0/internal/database"
	"wb_L0/internal/nats"
)

func main() {
    if err := godotenv.Load(); err != nil {
        log.Fatalf("Ошибка загрузки файла .env")
    }

    dbURL := os.Getenv("DATABASE_URL")
    if dbURL == "" {
        log.Fatalf("Значение DATABASE_URL не задано в файле .env")
    }

    ctx := context.Background()

    db, err := database.NewConnection(ctx, dbURL)
    if err != nil {
        log.Fatalf("Не удалось подключиться к базе данных: %v", err)
    }
    defer db.Close()

    orderCache := cache.New()

    log.Println("Восстановление кэша из базы данных...")
    ordersFromDB, err := db.GetAllOrders(ctx)
    if err != nil {
        log.Fatalf("Не удалось восстановить кэш из базы данных: %v", err)
    }
    orderCache.Restore(ordersFromDB)
    log.Println("Кеш успешно восстановлен")

    natsURL := "nats://localhost:4222"
    subscriber, err := nats.NewSubscriber(natsURL)
    if err != nil {
        log.Fatalf("Ошибка подключения к NATS: %v", err)
    }
    defer subscriber.Close()

    if err := subscriber.Subscribe(db, orderCache); err != nil {
        log.Fatalf("Ошибка подписки на канал NATS: %v", err)
    }

    router := mux.NewRouter()
    router.HandleFunc("/order", getOrderHandler(orderCache)).Methods("GET")
    router.PathPrefix("/").Handler(http.FileServer(http.Dir("./web/")))

    go func() {
        log.Println("Запуск HTTP сервера на :8080")
        if err := http.ListenAndServe(":8080", router); err != nil && err != http.ErrServerClosed {
            log.Fatalf("Ошибка запуска HTTP сервера: %v", err)
        }
    }()

    log.Println("Приложение запущено...")

    select {}
}

func getOrderHandler(c *cache.Cache) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        orderUID := r.URL.Query().Get("id")
        if orderUID == "" {
            http.Error(w, "Отсутствует параметр запроса 'id'", http.StatusBadRequest)
            return
        }

        order, found := c.Get(orderUID)
        if !found {
            http.Error(w, "Заказ не найден", http.StatusNotFound)
            return
        }

        w.Header().Set("Content-Type", "application/json")
        if err := json.NewEncoder(w).Encode(order); err != nil {
            http.Error(w, "Не удалось закодировать заказ в JSON", http.StatusInternalServerError)
            return
        }
    }
}