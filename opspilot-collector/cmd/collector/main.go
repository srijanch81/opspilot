package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/config"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/publisher"
)

func main() {
	var configPath string
	flag.StringVar(&configPath, "config", "/etc/opspilot/collector.json", "-config=path_to_config.json")
	flag.Parse()

	//load config
	if configErr := config.ConfigLoader(configPath); configErr != nil {
		log.Fatalf("ERROR config loading failed %v", configErr)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if producer, kafkaInitError := publisher.NewKafkaPublisher(config.EnvConfig.KafkaBrokers, config.EnvConfig.Topic, config.EnvConfig.FlushDuration, func(err error) { stop() }); kafkaInitError != nil {
		log.Fatalf("ERROR initializing kafka producer %v", kafkaInitError)
	} else {
		publisher.GlobalKafkaProducer = producer
	}
	log.Printf("INFO Setup initialized")

	<-ctx.Done()
	if left := publisher.GlobalKafkaProducer.Close(); left > 0 {
		log.Printf("WARN %d messages not delivered at shutdown", left)
		os.Exit(1)
	}

}
