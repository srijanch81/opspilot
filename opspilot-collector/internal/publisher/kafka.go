package publisher

import (
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/model"
)

const (
	maxProduceAttempts = 5
	queueBackOffMs     = 100
	metadataTimeoutMs  = 10000
	defaultMaxBytes    = 1_000_000 //must match borker message.max.bytes
)

var (
	GlobalKafkaProducer Producer
	ErrProducerClosed   = errors.New("kafka producer closed")
	ErrProducerFatal    = errors.New("kafka producer in fatal state")
	ErrPayloadTooLarge  = errors.New("payload exceed max message size")
)

type Producer interface {
	Produce(message []byte) error
	Close() int
	Healthy() bool
	Stats() model.Stats
	ProduceWithKey(key []byte, value []byte, msgId string) error
}

type KafkaProducer struct {
	P             *kafka.Producer
	topic         string
	flushDuration int
	maxBytes      int
	mu            sync.RWMutex
	closed        bool
	fatal         atomic.Bool
	delivered     atomic.Uint64
	failed        atomic.Uint64
	onFatal       func(error)
}

func (k *KafkaProducer) Produce(message []byte) error {
	log.Printf("INFO message %v pushed to topic %v", message, k.topic)

	k.mu.RLock()
	defer k.mu.RUnlock()

	if k.closed {
		return ErrProducerClosed
	}

	if k.fatal.Load() {
		return ErrProducerFatal
	}

	if len(message) > k.maxBytes {
		return fmt.Errorf("%w: %d > %d", ErrPayloadTooLarge, len(message), k.maxBytes)
	}

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &k.topic,
			Partition: kafka.PartitionAny,
		},
		Value: message,
	}

	var err error

	for attempt := 0; attempt < maxProduceAttempts; attempt++ {
		err = k.P.Produce(msg, nil)
		kErr, ok := err.(kafka.Error)

		if err == nil || !ok || kErr.Code() != kafka.ErrQueueFull {
			return err
		}
		k.P.Flush(queueBackOffMs << attempt)
	}
	return fmt.Errorf("queue still full after %d attempts: %w", maxProduceAttempts, err)
}

func (k *KafkaProducer) Close() int {
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return 0
	}
	k.closed = true //blocks 	new produce call before flushing
	k.mu.Unlock()
	left := k.P.Flush(k.flushDuration)
	k.P.Close()
	return left
}

func (k *KafkaProducer) Healthy() bool {
	return !k.fatal.Load()
}

func NewKafkaPublisher(bootstrapServer []string, topic string, flushDuration int, onFatal func(error)) (Producer, error) {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":                     strings.Join(bootstrapServer, ","),
		"acks":                                  "all",
		"enable.idempotence":                    true,
		"max.in.flight.requests.per.connection": 5,
		"message.timeout.ms":                    120000, // how long to keep retrying a message
		"message.max.bytes":                     defaultMaxBytes,
		"queue.buffering.max.messages":          200000,
	})
	if err != nil {
		return nil, fmt.Errorf("error while setting up kafka producer %v", err)
	}

	k := &KafkaProducer{
		P: p, topic: topic, flushDuration: flushDuration, maxBytes: defaultMaxBytes, onFatal: onFatal,
	}

	go k.handleEvents()
	return k, nil
}

func (k *KafkaProducer) handleEvents() {
	for e := range k.P.Events() { //ends when Close() closes the channel

		switch ev := e.(type) {
		case *kafka.Message:
			if ev.TopicPartition.Error != nil {
				k.failed.Add(1)
				log.Printf("ERROR kafka delivery failed parition=%v: %v", ev.TopicPartition, ev.TopicPartition.Error)

				continue
			}
			k.delivered.Add(1)
		case kafka.Error:
			k.handleError(ev)
		}

	}
}

func (k *KafkaProducer) handleError(err kafka.Error) {
	if !err.IsFatal() {
		log.Printf("WARN kafka: %v", err)
		return
	}

	k.fatal.Store(true)

	log.Printf("FATAL kafka: %v", err)
	if k.onFatal != nil {
		k.onFatal(err) // main cancels its context and exit non zero
	}
}

func (k *KafkaProducer) Stats() model.Stats {
	return model.Stats{
		Delivered: k.delivered.Load(),
		Failed:    k.failed.Load(),
		QueueLen:  k.P.Len(),
	}
}

func (k *KafkaProducer) ProduceWithKey(key []byte, value []byte, msgId string) error {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if k.closed {
		return ErrProducerClosed
	}

	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic: &k.topic, Partition: kafka.PartitionAny,
		},
		Key:   key,
		Value: value,
		Headers: []kafka.Header{
			{
				Key:   "message_id",
				Value: []byte(msgId),
			},
		},
	}

	return k.P.Produce(msg, nil)
}
