package utils

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type SQSDelivery struct {
	Message
	queueUrl      string
	receiptHandle string
	ctx           context.Context
	sqsClient     *sqs.Client
	logger        *slog.Logger
}

func (sd SQSDelivery) Ack() error {
	if sd.receiptHandle == "" {
		return fmt.Errorf("missing SQS receipt handle")
	}
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(sd.ctx), 5*time.Second)
	defer cancel()
	_, err := sd.sqsClient.DeleteMessage(ackCtx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(sd.queueUrl),
		ReceiptHandle: aws.String(sd.receiptHandle),
	})
	if err != nil {
		sd.logger.Error("Couldn't delete message from queue", "QueueUrl", sd.queueUrl, "err", err)
	}
	return err
}

type SqsActions struct {
	sqsClient *sqs.Client
	logger *slog.Logger
	waitTime int32
}

func (actor SqsActions) GetMessages(ctx context.Context, queueUrl string, maxMessages int) ([]Delivery, error) {
	var messages []Delivery
	maxMessagesInt32 := int32(maxMessages)
	result, err := actor.sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(queueUrl),
		MaxNumberOfMessages: maxMessagesInt32,
		WaitTimeSeconds:     actor.waitTime,
		MessageAttributeNames: []string{"All"},
		AttributeNames: []types.QueueAttributeName{"All"},
	})
	if err != nil {
		actor.logger.Error("Couldn't get messages from queue", "QueueUrl", queueUrl, "err", err)
	} else {
		for _, message := range result.Messages {
			newMessage := SQSDelivery{
				Message: Message{
					ID:       aws.ToString(message.MessageId),
					Body:     aws.ToString(message.Body),
					Metadata: make(map[string]string),
				},
				queueUrl:      queueUrl,
				receiptHandle: aws.ToString(message.ReceiptHandle),
				ctx:           ctx,
				sqsClient:     actor.sqsClient,
				logger:        actor.logger,
			}
			// Copy SQS MessageAttributes into Metadata without mixing them with transport state.
			for key, attr := range message.MessageAttributes {
				if attr.StringValue != nil {
					newMessage.Metadata[key] = *attr.StringValue
				}
			}
			messages = append(messages, newMessage)
		}
	}
	return messages, err
}

func (actor SqsActions) DeleteMessage(ctx context.Context, queueUrl string, message Message) error {
	// NOTE: should this be handled on the ones that use this functionality?
	// WARNING: should i add a check for receiptHandle here? this feels stupid.
	receiptHandle := message.Metadata["ReceiptHandle"]
	_, err := actor.sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueUrl),
		ReceiptHandle: &receiptHandle,
	})
	if err != nil {
		actor.logger.Error("Couldn't delete message from queue", "QueueUrl", queueUrl, "err", err)
	}
	return err
}

func (actor SqsActions) DeleteMessages(ctx context.Context, queueUrl string, messages []Message) error {
	entries := make([]types.DeleteMessageBatchRequestEntry, len(messages))
	for msgIndex := range messages {
		entries[msgIndex].Id = aws.String(fmt.Sprintf("%v", msgIndex))
		entries[msgIndex].ReceiptHandle = aws.String(messages[msgIndex].Metadata["ReceiptHandle"])
	}
	_, err := actor.sqsClient.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{
		Entries:  entries,
		QueueUrl: aws.String(queueUrl),
	})
	if err != nil {
		actor.logger.Error("Couldn't delete messages from queue", "QueueUrl", queueUrl, "err", err)
	}
	return err
}

func CreateSqsClient(ctx context.Context, logger *slog.Logger) (*SqsActions, error) {
  sdkConfig, err := config.LoadDefaultConfig(
  	ctx,
  	config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("AKID", "SECRET_KEY", "TOKEN"),),
  	config.WithRegion("us-east-1"),
  )
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}
	sqsClient := sqs.NewFromConfig(
		sdkConfig, 
		func (o *sqs.Options) {
			endpoint_url := os.Getenv("SQS_ENDPOINT_URL")
			if endpoint_url == "" {
				endpoint_url = "http://localhost:9324"
			}
			o.BaseEndpoint = aws.String(endpoint_url)
		},
	)
	waitTime := os.Getenv("SQS_MAX_WAIT_TIME")
	if waitTime == ""{
		waitTime = "2"
	}
	parsedWaitTime, err := strconv.ParseInt(waitTime, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("wait time parsing failed: %w", err)
	}
  sqsClientImpl := SqsActions{sqsClient, logger, int32(parsedWaitTime)}
  return &sqsClientImpl, nil
}
