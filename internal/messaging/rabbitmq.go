package messaging

import (
	"fmt"
	"log"

	"github.com/streadway/amqp"
)

type RabbitMQPublisher struct {
	ch         *amqp.Channel
	routingKey string // routingKey is the key used to route messages to the appropriate queue
}

type RabbitMQConsumer struct {
	ch         *amqp.Channel
	routingKey string // routingKey is the key used to route messages to the appropriate queue
}

func NewRabbitMQPublisher(routingKey string) (*RabbitMQPublisher, error) {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Printf("Failed to connect to RabbitMQ: %s", err)
		return nil, fmt.Errorf("failed to connect to RabbitMQ: %w", err)

	}

	ch, err := conn.Channel()
	if err != nil {
		log.Printf("Failed to open a channel: %s", err)
		return nil, fmt.Errorf("failed to open a channel: %w", err)
	}

	_, err = ch.QueueDeclare(
		routingKey, // name
		false,      // durable
		false,      // delete when unused
		false,      // exclusive
		false,      // no-wait
		nil,        // arguments
	)
	if err != nil {
		log.Printf("Failed to declare queue: %s", err)
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	return &RabbitMQPublisher{ch: ch, routingKey: routingKey}, nil
}

func NewRabbitMQConsumer(routingKey string) (*RabbitMQConsumer, error) {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Printf("Failed to connect to RabbitMQ: %s", err)
		return nil, fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		log.Printf("Failed to open a channel: %s", err)
		return nil, fmt.Errorf("failed to open a channel: %w", err)
	}

	_, err = ch.QueueDeclare(
		routingKey, // name
		false,		// durable
		false,		// delete when unused
		false,		// exclusive
		false,		// no-wait
		nil,		// arguments
	)
	if err != nil {
		log.Printf("Failed to declare queue: %s", err)
		return nil, fmt.Errorf("failed to declare queue: %w", err)
	}

	return &RabbitMQConsumer{ch: ch, routingKey: routingKey}, nil
}

func (p *RabbitMQPublisher) Publish(msg string) error {
	err := p.ch.Publish(
		"",           // exchange
		p.routingKey, // routing key
		false,        // mandatory
		false,        // immediate
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(msg),
		},
	)
	return err
}

func (c *RabbitMQConsumer) Consume() {
	msgs, err := c.ch.Consume(
		c.routingKey, // queue
		"",           // consumer
		true,         // auto-ack
		false,        // exclusive
		false,        // no-local
		false,        // no-wait
		nil,          // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %s", err)
	}

	forever := make(chan bool)
	go func() {
		for msg := range msgs {
			log.Printf("Received a message: %s", msg.Body)
		}
	}()
	log.Println("Waiting for messages. To exit press CTRL+C")
	<-forever
}

func (p *RabbitMQPublisher) Close() error {
	return p.ch.Close()
}

func (c *RabbitMQConsumer) Close() error {
	return c.ch.Close()
}
