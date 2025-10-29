package nats

import (
    "context"
    "encoding/json"
    "fmt"
    "log"
    "time"

    "github.com/nats-io/stan.go"
    "wb_L0/internal/cache"
    "wb_L0/internal/database"
    "wb_L0/internal/models"
)

const (
    clusterID = "test-cluster" 
    clientID  = "wb_L0-subscriber" 
    channel   = "wb_L0"
    durable   = "wb_L0-service-durable"
)

type Subscriber struct {
    conn stan.Conn
}

func NewSubscriber(url string) (*Subscriber, error) {
    conn, err := stan.Connect(clusterID, clientID, stan.NatsURL(url))
    if err != nil {
        return nil, fmt.Errorf("ошибка подключения к NATS Streaming: %w", err)
    }
    log.Println("Успешное подключение к NATS Streaming!")
    return &Subscriber{conn: conn}, nil
}

func (s *Subscriber) Close() {
    s.conn.Close()
}

func (s *Subscriber) Subscribe(db *database.Database, c *cache.Cache) error {
    msgHandler := func(msg *stan.Msg) {
        log.Printf("Получено сообщение: %s", msg.Sequence)

        var order models.Order
        if err := json.Unmarshal(msg.Data, &order); err != nil {
            log.Printf("Ошибка парсинга JSON: %v. Данные сообщения: %s", err, string(msg.Data))
            msg.Ack()
            return
        }

        if order.OrderUID == "" {
            log.Printf("Получено сообщение с пустым order_uid. Пропуск сообщения.")
            msg.Ack()
            return
        }

        if err := db.SaveOrder(context.Background(), order); err != nil {
            log.Printf("Ошибка сохранения заказа %s в БД: %v. Повтор попытки.", order.OrderUID, err)
            return
        }

        c.Set(order)

        msg.Ack()
        log.Printf("Успешно обработанный и подтвержденный заказ %s", order.OrderUID)
    }

    _, err := s.conn.Subscribe(channel, msgHandler,
        stan.DurableName(durable),
        stan.SetManualAckMode(),
        stan.AckWait(30*time.Second),
    )

    if err != nil {
        return fmt.Errorf("ошибка подписки на канал %s: %w", channel, err)
    }

    log.Printf("Успешная подписка на канал '%s' с durable name '%s'", channel, durable)
    return nil
}