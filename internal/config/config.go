package config

import "os"

// Config holds runtime settings for the consumer service.
type Config struct {
	Broker     string
	Topic      string
	GroupID    string
	OutputFile string
}

// Load returns config from environment variables with local defaults.
func Load() Config {
	return Config{
		Broker:     getEnv("KAFKA_BROKER", "localhost:9092"),
		Topic:      getEnv("KAFKA_TOPIC", "activity-logs"),
		GroupID:    getEnv("KAFKA_GROUP", "activity-log-consumer"),
		OutputFile: getEnv("OUTPUT_FILE", "data/activity_logs.json"),
	}
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}
