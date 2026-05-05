package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"activity-log-consumer/internal/config"
	"activity-log-consumer/internal/consumer"
)

func main() {
	cfg := config.Load()

	c, err := consumer.New(cfg)
	if err != nil {
		log.Fatalf("[main] failed to create consumer: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithCancel(context.Background())

	// listen for Ctrl+C or SIGTERM (Windows Service stop)
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		received := <-sig
		log.Printf("[main] received signal: %v — shutting down gracefully", received)
		cancel()
	}()

	if err := c.Run(ctx); err != nil {
		log.Fatalf("[main] consumer error: %v", err)
	}

	log.Println("[main] shutdown complete")
}
