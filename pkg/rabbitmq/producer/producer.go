package producer

import (
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"golang.org/x/net/context"
	"k8s.io/apimachinery/pkg/util/json"
	"log"
	"os"
	"time"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
)

func ProducerRabbitmq(message interface{}) error {

	hostname := os.Getenv("RABBITMQ_SERVICE")

	rabbitmqString := fmt.Sprintf("amqp://guest:guest@%s:5672/", hostname)

	conn, err := amqp.Dial(rabbitmqString)
	if err != nil {
		logger.Printf("ERROR: Failed to connect to RabbitMQ: %v\n", err)
		return err
	}

	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		logger.Printf("ERROR: Failed to open a channel: %v\n", err)
		return err
	}

	defer ch.Close()

	// declare queue
	q, err := ch.QueueDeclare(
		"rbac-resources", // name
		false,            // durable
		false,            // delete when unused
		false,            // exclusive
		false,            // no-wait
		nil,              // arguments
	)
	if err != nil {
		logger.Printf("ERROR: Failed to declare a queue: %v\n", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Marshal data to JSON
	bodyBytes, err := json.Marshal(message)
	if err != nil {
		logger.Printf("ERROR: Failed to encode message: %v\n", err)
		return err
	}

	// publish message to queue
	err = ch.PublishWithContext(ctx,
		"",     // exchange
		q.Name, // routing key
		false,  // mandatory
		false,  // immediate
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        bodyBytes,
		})
	if err != nil {
		logger.Printf("ERROR: Failed to publish a message: %v\n", err)
		return err
	}
	logger.Printf("INFO: [x] Sent %s\n", bodyBytes)
	return nil
}
