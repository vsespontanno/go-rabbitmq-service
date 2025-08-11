package client

import (
	"context"
	"fmt"

	"github.com/vsespontanno/go-rabbitmq-service/internal/messaging"
	"github.com/vsespontanno/go-rabbitmq-service/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCClient struct {
	Endpoint     string
	PhagalClient proto.PhagalServiceClient
	Consumer     *messaging.RabbitMQConsumer
}

func NewGRPCClient(endpoint string, Consumer *messaging.RabbitMQConsumer) (*GRPCClient, error) {
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Println("Error while making new client: ", err)
		return nil, err
	}
	client := proto.NewPhagalServiceClient(conn)
	return &GRPCClient{Endpoint: endpoint, PhagalClient: client, Consumer: Consumer}, nil
}

func (c *GRPCClient) ProcessRequest(ctx context.Context, in *proto.Request) (*proto.Response, error) {
	resp, err := c.PhagalClient.ProcessRequest(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("error calling ProcessRequest: %w", err)
	}

	return resp, nil
}
