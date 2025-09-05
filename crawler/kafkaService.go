package crawler

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"log/slog"
)

type urlKafkaMessage struct {
	url string
}

type KafkaService struct {
	logger   *slog.Logger
	producer *kafka.Producer
	consumer *kafka.Consumer
}

func NewKafkaService(logger *slog.Logger) KafkaService {
	return KafkaService{
		logger: logger,
	}
}

func (ks *KafkaService) ConnectToProducer(topic string) error {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  "localhost:9092",
		"acks":               "all",
		"enable.idempotence": "true",
	})
	if err != nil {
		return err
	}
	ks.producer = p
	return nil
}

func (ks *KafkaService) ConnectToConsumer() error {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":       "localhost:9092",
		"group.id":                "events-processor",
		"auto.offset.reset":       "earliest",
		"enable.auto.commit":      true,
		"auto.commit.interval.ms": 5000,
	})
	if err != nil {
		return err
	}
	ks.consumer = c
	return nil
}

func (ks *KafkaService) sendURL(topic string, msg urlKafkaMessage) {
	if ks.producer == nil {
		ks.logger.Error("Kafka producer is not connected. Can not send URLs.")
		return
	}

	jsonMsg, err := EncodeJSON(msg)

	if err != nil {
		ks.logger.Error("could not encode UrlKafkaMessage into JSON")
		return
	}

	ks.logger.Debug("Kafka message sent", slog.String(msg.url, string(jsonMsg)))

	_ = ks.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Key:            []byte(msg.url),
		Value:          jsonMsg,
	}, nil)
	ks.producer.Flush(5000)
}

func (ks *KafkaService) listenForUrl(ctx context.Context, urlKafkaMessageChan chan<- urlKafkaMessage) {
	if ks.consumer == nil {
		ks.logger.Error("Kafka consumer is not connected. Can not listen for kafka messages")
		return
	}

	for {

		select {
		case <-ctx.Done():
			return
		default:
			// Noop
		}

		ev := ks.consumer.Poll(100)
		switch m := ev.(type) {
		case *kafka.Message:
			msg, err := DecodeJSON[urlKafkaMessage](m.Value)
			if err != nil {
				ks.logger.Error("could not decode Kafka message with error: " + err.Error())
				break
			}
			_, _ = ks.consumer.StoreOffsets([]kafka.TopicPartition{m.TopicPartition})
			urlKafkaMessageChan <- msg
		case kafka.Error:
			ks.logger.Error("Kafka encountered an error: ", slog.String("kafka_message_error", m.Error()))
		}
	}
}

var ErrEmptyPayload = errors.New("empty kafka payload")

func DecodeJSON[T any](b []byte) (T, error) {
	var zero T
	if len(b) == 0 {
		return zero, ErrEmptyPayload
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		return zero, err
	}
	return v, nil
}

// EncodeJSON encodes a Go struct of type T into JSON bytes.
func EncodeJSON[T any](v T) ([]byte, error) {
	return json.Marshal(v)
}
