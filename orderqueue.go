package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/go-amqp"
)

func getOrdersFromQueue() ([]Order, error) {
	ctx := context.Background()
	var orders []Order

	orderQueueName := os.Getenv("ORDER_QUEUE_NAME")
	if orderQueueName == "" {
		return nil, errors.New("ORDER_QUEUE_NAME is not set")
	}

	useWorkloadIdentityAuth := os.Getenv("USE_WORKLOAD_IDENTITY_AUTH")
	orderQueueHostName := os.Getenv("AZURE_SERVICEBUS_FULLYQUALIFIEDNAMESPACE")
	if orderQueueHostName == "" {
		orderQueueHostName = os.Getenv("ORDER_QUEUE_HOSTNAME")
	}

	if orderQueueHostName != "" && useWorkloadIdentityAuth == "true" {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("failed to obtain workload identity credential: %w", err)
		}

		log.Printf("TIMING: Credential created")

		client, err := azservicebus.NewClient(orderQueueHostName, cred, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create Service Bus client: %w", err)
		}

		log.Printf("TIMING: Service Bus client created")

		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := client.Close(closeCtx); err != nil {
				log.Printf("Service Bus client close error: %v", err)
			}
		}()

		receiver, err := client.NewReceiverForQueue(orderQueueName, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create receiver: %w", err)
		}

		log.Printf("TIMING: Receiver created")

		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := receiver.Close(closeCtx); err != nil {
				log.Printf("Service Bus receiver close error: %v", err)
			}
		}()

		receiveCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()

		messages, err := receiver.ReceiveMessages(receiveCtx, 10, nil)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				log.Printf("No new orders received from Service Bus")
				return orders, nil
			}
			return nil, fmt.Errorf("failed to receive messages: %w", err)
		}

		log.Printf("TIMING: ReceiveMessages returned")

		for _, message := range messages {
			log.Printf("Message received: %s", string(message.Body))

			var jsonStr string
			if err := json.Unmarshal(message.Body, &jsonStr); err != nil {
				return nil, fmt.Errorf("failed to deserialize message: %w", err)
			}

			order, err := unmarshalOrderFromQueue([]byte(jsonStr))
			if err != nil {
				return nil, fmt.Errorf("failed to unmarshal order: %w", err)
			}

			orders = append(orders, order)

			if err := receiver.CompleteMessage(context.Background(), message, nil); err != nil {
				return nil, fmt.Errorf("failed to complete message: %w", err)
			}
		}
	} else {
		orderQueueUri := os.Getenv("ORDER_QUEUE_URI")
		if orderQueueUri == "" {
			return nil, errors.New("ORDER_QUEUE_URI is not set")
		}

		orderQueueUsername := os.Getenv("ORDER_QUEUE_USERNAME")
		if orderQueueUsername == "" {
			return nil, errors.New("ORDER_QUEUE_USERNAME is not set")
		}

		orderQueuePassword := os.Getenv("ORDER_QUEUE_PASSWORD")
		if orderQueuePassword == "" {
			return nil, errors.New("ORDER_QUEUE_PASSWORD is not set")
		}

		conn, err := amqp.Dial(ctx, orderQueueUri, &amqp.ConnOptions{
			SASLType: amqp.SASLTypePlain(orderQueueUsername, orderQueuePassword),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to connect to order queue: %w", err)
		}
		defer conn.Close()

		session, err := conn.NewSession(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create AMQP session: %w", err)
		}

		receiver, err := session.NewReceiver(ctx, orderQueueName, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create receiver: %w", err)
		}
		defer receiver.Close(ctx)

		for {
			receiveCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
			msg, err := receiver.Receive(receiveCtx, nil)
			cancel()

			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					break
				}
				return nil, fmt.Errorf("failed to receive message: %w", err)
			}

			order, err := unmarshalOrderFromQueue(msg.GetData())
			if err != nil {
				return nil, fmt.Errorf("failed to unmarshal order: %w", err)
			}

			orders = append(orders, order)

			if err := receiver.AcceptMessage(ctx, msg); err != nil {
				orders = orders[:len(orders)-1]
				return nil, fmt.Errorf("failed to accept message: %w", err)
			}
		}
	}

	return orders, nil
}

func unmarshalOrderFromQueue(data []byte) (Order, error) {
	var order Order

	if err := json.Unmarshal(data, &order); err != nil {
		log.Printf("failed to unmarshal order: %v", err)
		return Order{}, err
	}

	order.OrderID = strconv.Itoa(rand.Intn(100000))
	order.Status = Pending

	return order, nil
}
