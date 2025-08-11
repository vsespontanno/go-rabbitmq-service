package server

import (
	"context"
	"fmt"
	"log"

	"github.com/vsespontanno/go-rabbitmq-service/internal/messaging"
	"github.com/vsespontanno/go-rabbitmq-service/internal/proto"
)

type GRPCServer struct {
	proto.UnimplementedPhagalServiceServer
	publisher *messaging.RabbitMQPublisher
}

func NewGRPCServer(publisher *messaging.RabbitMQPublisher) *GRPCServer {
	return &GRPCServer{publisher: publisher}
}

func (s *GRPCServer) ProcessRequest(ctx context.Context, in *proto.Request) (*proto.Response, error) {
	log.Printf("Message received: %s\n", in.Query)
	err := s.publisher.Publish(in.Query)
	if err != nil {
		log.Printf("Failed to publish message: %s", err)
		return nil, err
	}
	fmt.Printf("Message published: %s\n", in.Query)
	return &proto.Response{Result: "Thanks!"}, nil
}
