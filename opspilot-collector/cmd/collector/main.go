package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/config"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/publisher"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/server"
)

func main() {
	os.Exit(run())
}

// run returns the process exit code. Kept separate from main so defers run before exit.
func run() int {
	var configPath string
	flag.StringVar(&configPath, "config", "/etc/opspilot/collector.json", "path to collector config file")
	flag.Parse()

	//load config
	if configErr := config.ConfigLoader(configPath); configErr != nil {
		log.Printf("ERROR config loading failed %v", configErr)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// fatal Kafka errors are signalled here so the process exits non-zero
	fatalCh := make(chan error, 1)
	onFatal := func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	producer, kafkaInitError := publisher.NewKafkaPublisher(config.EnvConfig.KafkaBrokers, config.EnvConfig.Topic, config.EnvConfig.FlushDuration, onFatal)
	if kafkaInitError != nil {
		log.Printf("ERROR initializing kafka producer %v", kafkaInitError)
		return 1
	}
	publisher.GlobalKafkaProducer = producer
	log.Printf("INFO Setup initialized")

	server, serverErr := server.NewServer(fmt.Sprintf(":%v", config.EnvConfig.ServerPort))
	if serverErr != nil {
		log.Printf("ERROR initializing app server %v", serverErr)
		return 1
	}

	exitCode := 0
	select {
	case <-ctx.Done():
		log.Printf("Shutdown server %v", server.Shutdown())
	case err := <-fatalCh:
		log.Printf("ERROR kafka fatal, shutting down: %v", err)
		exitCode = 1
	}

	if left := publisher.GlobalKafkaProducer.Close(); left > 0 {
		log.Printf("WARN %d messages not delivered at shutdown", left)
		exitCode = 1
	}
	return exitCode
}
