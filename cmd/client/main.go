package main

import (
	"context"
	"fmt"
	"log"

	"github.com/vsespontanno/go-rabbitmq-service/internal/client"
	"github.com/vsespontanno/go-rabbitmq-service/internal/messaging"
	"github.com/vsespontanno/go-rabbitmq-service/internal/proto"
)

const endpoint = "localhost:8282"

func main() {
	ctx := context.Background()
	consumer, err := messaging.NewRabbitMQConsumer("test-test")
	if err != nil {
		log.Fatalf("Failed to create RabbitMQ consumer: %s", err)
	}
	grpcClient, err := client.NewGRPCClient(endpoint, consumer)
	if err != nil {
		log.Fatal("Error while connecting grpc-client")
	}
	grpcClient.ProcessRequest(ctx, &proto.Request{Query: "Проверка связи"})
	fmt.Println("Ping is sent!")

	consumer.Consume()
}
