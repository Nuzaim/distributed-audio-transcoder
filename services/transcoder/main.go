package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os/signal"
	"sync"
	"syscall"
	"transcoder-service/utils"
)

type sqsMessageBody struct {
	Job_id     string `json:"job_id"`
	Input_path string `json:"input_path"`
}

func wrapperForCreateHlsStream(delivery utils.Delivery, ctx context.Context, logger *slog.Logger) error {
	message := delivery.GetMessage()
	attr, ok := message.Metadata["content_type"]
	if !ok || attr == "" {
		return fmt.Errorf("missing or empty content_type message attribute")
	}
	if attr != "application/json"{
		return fmt.Errorf("not a json message")
	}
	if message.Body == "" {
		return fmt.Errorf("missing SQS message body")
	}
	messageBody := &sqsMessageBody{}
	err := json.Unmarshal([]byte(message.Body), messageBody)
	if err != nil{
		return fmt.Errorf("decoding message body failed: %w", err)
	}
	if messageBody.Input_path == "" {
		return fmt.Errorf("empty input_path in message body")
	}
	return utils.CreateHlsStream(messageBody.Input_path, ctx, logger)
}

func main() {
	logger := utils.NewLogger()
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// TODO: Make worker count (currently 4) and channel capacities (currently 5) configurable
	// via environment variables or configuration flags. Buffer limits should be tuned relative
	// to worker pool size and SQS prefetch batch size to prevent excessive memory holding.
	messagesChan := make(chan utils.Delivery, 5)
	processedMessages := make(chan utils.Delivery, 5)
	numPoolWorkers := 4
	wg := utils.CreateInfinitelyConsumingWorkerPool(numPoolWorkers, wrapperForCreateHlsStream, messagesChan, processedMessages, logger, ctx)
	logger.Info("Worker pool created", "PoolWorkers", numPoolWorkers)

	// AWS credentials use the SDK's default credential provider chain; queue URL, endpoint, and region
	// should be made configurable for production deployments.
	var consumer utils.Consumer
	consumer, err := utils.CreateSqsClient(ctx, logger)
	if err != nil {
		logger.Error("Failed to create consumer", "err", err)
		return
	}
	var deletionWg sync.WaitGroup
	deletionWg.Go(func(){
		for processedMessage := range processedMessages {
			err := processedMessage.Ack()
			if err != nil {
				logger.Error("Failed to acknowledge finished message from queue", "err", err, "messageId", processedMessage.GetID())
				continue
			}
			logger.Info("Acknowledged the finished message", "messageId", processedMessage.GetID())
		}
	})
	for {
		messages, err := consumer.GetMessages(ctx, "/02-queue-with-dead-letter", 2)
		if err!=nil{
			if ctx.Err()!=nil {
				logger.Info("context cancelled", "err", err)
				// TODO: Reset the visibility timeout to 0 (using ChangeMessageVisibility) for any received but
				// unprocessed messages so other workers can immediately claim them instead of waiting for timeout expiry.

				// resetting visibility is related to sqs client, but not related to the consumer.
				break
			}
			logger.Error("get messages from SQS queue", "err", err)
			continue
		}
		for _, message := range messages{
			messagesChan <- message
		}
	}
	close(messagesChan)
	logger.Info("Channel closed")
	wg.Wait()
	deletionWg.Wait()
}
