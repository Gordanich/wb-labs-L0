package database

import (
    "context"
    "fmt"
    "log"

    "github.com/jackc/pgx/v5/pgxpool"
    "wb_L0/internal/models"
)

type Database struct {
    Pool *pgxpool.Pool
}


func NewConnection(ctx context.Context, connString string) (*Database, error) {
    pool, err := pgxpool.New(ctx, connString)
    if err != nil {
        return nil, fmt.Errorf("не удается создать пул подключений: %w", err)
    }

    err = pool.Ping(ctx)
    if err != nil {
        return nil, fmt.Errorf("не удается подключиться к базе данных: %w", err)
    }

    log.Println("Успешное подключение к базе данных!")
    return &Database{Pool: pool}, nil
}

func (db *Database) Close() {
    db.Pool.Close()
}

func (db *Database) SaveOrder(ctx context.Context, order models.Order) error {
    tx, err := db.Pool.Begin(ctx)
    if err != nil {
        return fmt.Errorf("не удалось начать транзакцию: %w", err)
    }

    defer tx.Rollback(ctx)

    _, err = tx.Exec(ctx, `
        INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT (order_uid) DO NOTHING`,
        order.OrderUID, order.TrackNumber, order.Entry, order.Locale, order.InternalSignature,
        order.CustomerID, order.DeliveryService, order.Shardkey, order.SmID, order.DateCreated, order.OofShard,
    )
    if err != nil {
        return fmt.Errorf("не удалось добавить заказ: %w", err)
    }

    _, err = tx.Exec(ctx, `
        INSERT INTO deliveries (order_uid, name, phone, zip, city, address, region, email)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (order_uid) DO NOTHING`,
        order.OrderUID, order.Delivery.Name, order.Delivery.Phone, order.Delivery.Zip,
        order.Delivery.City, order.Delivery.Address, order.Delivery.Region, order.Delivery.Email,
    )
    if err != nil {
        return fmt.Errorf("не удалось добавить доставку: %w", err)
    }

    _, err = tx.Exec(ctx, `
        INSERT INTO payments (order_uid, transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT (order_uid) DO NOTHING`,
        order.OrderUID, order.Payment.Transaction, order.Payment.RequestID, order.Payment.Currency,
        order.Payment.Provider, order.Payment.Amount, order.Payment.PaymentDt, order.Payment.Bank,
        order.Payment.DeliveryCost, order.Payment.GoodsTotal, order.Payment.CustomFee,
    )
    if err != nil {
        return fmt.Errorf("не удалось добавить оплату: %w", err)
    }

    for _, item := range order.Items {
    _, err = tx.Exec(ctx, `
        INSERT INTO items (order_uid, chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (order_uid, chrt_id) DO NOTHING`,
        order.OrderUID, item.ChrtID, item.TrackNumber, item.Price, item.RID,
        item.Name, item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status,
    )
    if err != nil {
        return fmt.Errorf("не удалось добавить товар: %w", err)
    }
    }

    if err = tx.Commit(ctx); err != nil {
        return fmt.Errorf("не удалось совершить транзакцию: %w", err)
    }

    log.Printf("Заказ %s сохранен в базе данных", order.OrderUID)
    return nil
}

func (db *Database) GetAllOrders(ctx context.Context) (map[string]models.Order, error) {
    orders := make(map[string]models.Order)

    rows, err := db.Pool.Query(ctx, "SELECT * FROM orders")
    if err != nil {
        return nil, fmt.Errorf("не удалось запросить заказы: %w", err)
    }
    defer rows.Close()

    for rows.Next() {
        var order models.Order
        err := rows.Scan(
            &order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale,
            &order.InternalSignature, &order.CustomerID, &order.DeliveryService,
            &order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
        )
        if err != nil {
            return nil, fmt.Errorf("не удалось отсканировать строку заказа: %w", err)
        }
        orders[order.OrderUID] = order
    }

    deliveries, err := db.getDeliveries(ctx)
    if err != nil {
        return nil, err
    }
    for uid, delivery := range deliveries {
        if order, ok := orders[uid]; ok {
            order.Delivery = delivery
            orders[uid] = order
        }
    }

    payments, err := db.getPayments(ctx)
    if err != nil {
        return nil, err
    }
    for uid, payment := range payments {
        if order, ok := orders[uid]; ok {
            order.Payment = payment
            orders[uid] = order
        }
    }

    items, err := db.getItems(ctx)
    if err != nil {
        return nil, err
    }
    for uid, orderItems := range items {
        if order, ok := orders[uid]; ok {
            order.Items = orderItems
            orders[uid] = order
        }
    }

    return orders, nil
}

func (db *Database) getDeliveries(ctx context.Context) (map[string]models.Delivery, error) {
    deliveries := make(map[string]models.Delivery)
    rows, err := db.Pool.Query(ctx, "SELECT * FROM deliveries")
    if err != nil {
        return nil, fmt.Errorf("не удалось запросить доставки: %w", err)
    }
    defer rows.Close()
    for rows.Next() {
        var d models.Delivery
        var orderUID string
        err := rows.Scan(&orderUID, &d.Name, &d.Phone, &d.Zip, &d.City, &d.Address, &d.Region, &d.Email)
        if err != nil {
            return nil, fmt.Errorf("не удалось отсканировать строку доставки: %w", err)
        }
        deliveries[orderUID] = d
    }
    return deliveries, nil
}

func (db *Database) getPayments(ctx context.Context) (map[string]models.Payment, error) {
    payments := make(map[string]models.Payment)
    rows, err := db.Pool.Query(ctx, "SELECT * FROM payments")
    if err != nil {
        return nil, fmt.Errorf("не удалось запросить оплаты: %w", err)
    }
    defer rows.Close()
    for rows.Next() {
        var p models.Payment
        var orderUID string
        err := rows.Scan(&orderUID, &p.Transaction, &p.RequestID, &p.Currency, &p.Provider, &p.Amount, &p.PaymentDt, &p.Bank, &p.DeliveryCost, &p.GoodsTotal, &p.CustomFee)
        if err != nil {
            return nil, fmt.Errorf("не удалось отсканировать строку оплаты: %w", err)
        }
        payments[orderUID] = p
    }
    return payments, nil
}

func (db *Database) getItems(ctx context.Context) (map[string][]models.Item, error) {
    itemsMap := make(map[string][]models.Item)
    rows, err := db.Pool.Query(ctx, "SELECT * FROM items")
    if err != nil {
        return nil, fmt.Errorf("не удалось запросить товары: %w", err)
    }
    defer rows.Close()
    for rows.Next() {
        var i models.Item
        var orderUID string
        var itemID int 

        err := rows.Scan(
            &itemID,
            &orderUID,
            &i.ChrtID,
            &i.TrackNumber,
            &i.Price,
            &i.RID,
            &i.Name,
            &i.Sale,
            &i.Size,
            &i.TotalPrice,
            &i.NmID,
            &i.Brand,
            &i.Status,
        )
        if err != nil {
            return nil, fmt.Errorf("не удалось отсканировать строку товара: %w", err)
        }
        itemsMap[orderUID] = append(itemsMap[orderUID], i)
    }
    return itemsMap, nil
}