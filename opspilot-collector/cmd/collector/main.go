package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/config"
)

func init() {
	var configPath string
	flag.StringVar(&configPath, "config", "/etc/opspilot/collector.json", "-config=path_to_config.json")
	flag.Parse()

	//load config
	if configErr := config.ConfigLoader(configPath); configErr != nil {
		fmt.Printf("ERROR config loading failed %v", configErr)
		os.Exit(0)
	}

	//Initialize KafkaPublisher
}

func main() {

}
