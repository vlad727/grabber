package consumer

import (
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"grabber/pkg/resourcemanager"
	"k8s.io/apimachinery/pkg/util/json"
	"log"
	"os"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
)

func ConsumerRabbitmq() error {

	// get hostname of rabbitmq
	hostname := os.Getenv("RABBITMQ_SERVICE")

	// create connection string
	rabbitmqString := fmt.Sprintf("amqp://guest:guest@%s:5672/", hostname)

	// connect to rabbitmq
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
		return err
	}

	// msg with manual-ack ()
	msgs, err := ch.Consume(
		q.Name, // очередь
		"",     // consumer
		false,  // auto ask confirmation false because we wait confirmation
		false,  // exclusive
		false,  // local
		false,  // wait no wait
		nil,    // arguments
	)
	if err != nil {
		fmt.Printf("ERROR: Failed to register a consumer: %v\n", err)
		return err
	}

	var forever chan struct{}

	go func() {
		for d := range msgs {

			// the same struct we have in parserrouter package
			message := struct {
				Kind                    string            `json:"kind"`
				ServiceaccountNamespace string            `json:"serviceAccountNamespace"`
				Serviceaccount          string            `json:"serviceAccount"`
				Operation               string            `json:"operation"`
				Namespace               string            `json:"namespace"`
				ClusterRole             string            `json:"clusterRole"`
				Labels                  map[string]string `json:"labels"`
				ClusterRoleBinding      string            `json:"clusterRoleBinding"`
				RoleBindingData         interface{}       `json:"roleBindingData"`
			}{}

			// unmarshal data to our struct
			err := json.Unmarshal(d.Body, &message)
			if err != nil {
				logger.Printf("ERROR: Failed to unmarshal message: %v\n", err)
				d.Nack(false, true) // Повторно доставлять ошибку, не повторно-потреблять
				continue
			}

			// check what exactly we got
			logger.Printf("INFO: Received a message: %s\n", message.Kind)

			// again route data with switch case
			switch message.Kind {
			case "ServiceAccount":
				err = resourcemanager.OperateSa(message.ServiceaccountNamespace, message.Serviceaccount, message.Operation)
			case "Namespace":
				err = resourcemanager.OperateNs(message.ServiceaccountNamespace, message.Operation)
			case "ClusterRole":
				err = resourcemanager.OperateCr(message.ClusterRole, message.Labels, message.Operation)
			case "ClusterRoleBinding":
				err = resourcemanager.OperateCrb(message.ClusterRoleBinding, message.ClusterRole, message.Operation)
			case "RoleBinding":
				err = resourcemanager.OperateRb(message.RoleBindingData, message.Operation)
			default:
				log.Printf("Unknown resource kind: %s", message.Kind)
			}
			if err != nil {
				logger.Printf("ERROR: Processing failed: %v\n", err)
				d.Nack(false, true) // Сообщение будет снова поставлено в очередь
			} else {
				logger.Printf("INFO: Message processed successfully.")
				d.Ack(false) // Подтверждаем успешную обработку
			}
		}
	}()

	logger.Printf("INFO: [*] Waiting for messages. To exit press CTRL+C")
	<-forever
	return nil
}
