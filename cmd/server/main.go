package main

import (
	"fmt"
	"log"
	"net"

	"github.com/vsespontanno/go-rabbitmq-service/internal/messaging"
	"github.com/vsespontanno/go-rabbitmq-service/internal/proto"
	serv "github.com/vsespontanno/go-rabbitmq-service/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	grpcEndpoint := ":8282"
	publisher, err := messaging.NewRabbitMQPublisher("test-test")
	if err != nil {
		log.Fatalf("Failed to create RabbitMQ publisher: %s", err)
	}
	log.Fatal(makeGRPCTransport(grpcEndpoint, publisher))
}

func makeGRPCTransport(endpoint string, publisher *messaging.RabbitMQPublisher) error {
	ln, err := net.Listen("tcp", endpoint)
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()

	server := grpc.NewServer(grpc.Creds(insecure.NewCredentials()))
	proto.RegisterPhagalServiceServer(server, serv.NewGRPCServer(publisher))
	fmt.Println("GRPC transport running on port", endpoint)
	return server.Serve(ln)
}
