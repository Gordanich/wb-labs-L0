package main

import (
    "io/ioutil"
    "log"

    "github.com/nats-io/stan.go"
)

const (
    clusterID = "test-cluster" 
    clientID  = "owb_L0-subscriber-publisher" 
    channel   = "wb_L0"          
)

func main() {
    conn, err := stan.Connect(clusterID, clientID, stan.NatsURL("nats://localhost:4222"))
    if err != nil {
        log.Fatalf("Ошибка подключения к NATS Streaming: %v", err)
    }
    defer conn.Close()

    log.Println("Отправитель подключен к NATS Streaming!")

    data, err := ioutil.ReadFile("model.json")
    if err != nil {
        log.Fatalf("Ошибка чтения файла model.json: %v", err)
    }

    log.Printf("Публикация сообщения в канале '%s'...", channel)

    err = conn.Publish(channel, data)
    if err != nil {
        log.Fatalf("Ошибка публикации сообщения: %v", err)
    }

    log.Println("Сообщение успешно опубликовано!")
}