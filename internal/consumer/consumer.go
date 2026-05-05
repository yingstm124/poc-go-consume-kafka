package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"activity-log-consumer/internal/config"
	"activity-log-consumer/internal/model"
	"activity-log-consumer/internal/store"

	"github.com/twmb/franz-go/pkg/kgo" // sarame , confluent-kafka-go,  segmentio/kafka-go — github.com/segmentio/kafka-go
)

// ActivityLogConsumer polls Kafka and writes activity logs to the store.
type ActivityLogConsumer struct {
	cfg    config.Config
	client *kgo.Client
	store  *store.JSONStore
}

// New creates and connects the consumer. Returns error if Kafka is unreachable.
func New(cfg config.Config) (*ActivityLogConsumer, error) {
	store, err := store.NewJSONStore(cfg.OutputFile)
	if err != nil {
		return nil, fmt.Errorf("cannot open store: %w", err)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Broker),
		kgo.ConsumerGroup(cfg.GroupID),
		kgo.ConsumeTopics(cfg.Topic),
	)
	if err != nil {
		return nil, fmt.Errorf("cannot create kafka client: %w", err)
	}

	return &ActivityLogConsumer{
		cfg:    cfg,
		client: client,
		store:  store,
	}, nil
}

// Run starts the consume loop. Blocks until ctx is cancelled.
func (c *ActivityLogConsumer) Run(ctx context.Context) error {
	log.Printf("[consumer] started broker=%s topic=%s group=%s output=%s",
		c.cfg.Broker, c.cfg.Topic, c.cfg.GroupID, c.cfg.OutputFile)

	for {
		fetches := c.client.PollFetches(ctx)

		// context cancelled — clean shutdown
		if ctx.Err() != nil {
			log.Printf("[consumer] context cancelled — stopping poll loop")
			break
		}

		if fetches.IsClientClosed() {
			break
		}

		// log fetch-level errors but keep running
		fetches.EachError(func(topic string, partition int32, err error) {
			log.Printf("[consumer] fetch error topic=%s partition=%d: %v", topic, partition, err)
		})

		// collect the batch
		var batch []*model.ActivityLog

		fetches.EachRecord(func(r *kgo.Record) {
			entry, err := parseRecord(r)
			if err != nil {
				// bad message — log and skip, do not crash
				log.Printf("[consumer] bad record offset=%d partition=%d: %v — raw: %s",
					r.Offset, r.Partition, err, string(r.Value))
				return
			}
			batch = append(batch, entry)
		})

		// write the batch
		if len(batch) > 0 {
			if err := c.store.WriteBatch(batch); err != nil {
				log.Printf("[consumer] write error: %v", err)
				// do not commit offset — Kafka will redeliver this batch
				continue
			}

			log.Printf("[consumer] wrote batch size=%d total=%d", len(batch), c.store.Count())
		}

		// commit offsets only after successful write
		if err := c.client.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Printf("[consumer] commit error: %v", err)
		}
	}

	log.Printf("[consumer] stopped — total records written: %d", c.store.Count())
	return nil
}

// Close shuts down the Kafka client and closes the output file.
func (c *ActivityLogConsumer) Close() {
	c.client.Close()
	if err := c.store.Close(); err != nil {
		log.Printf("[consumer] error closing store: %v", err)
	}
}

// parseRecord deserializes a Kafka record into an ActivityLog.
func parseRecord(r *kgo.Record) (*model.ActivityLog, error) {
	var entry model.ActivityLog

	if err := json.Unmarshal(r.Value, &entry); err != nil {
		return nil, fmt.Errorf("json unmarshal failed: %w", err)
	}

	// validate required fields
	if entry.ID == "" {
		return nil, fmt.Errorf("missing required field: id")
	}
	if entry.ActivityType == "" {
		return nil, fmt.Errorf("missing required field: activity_type")
	}

	return &entry, nil
}
