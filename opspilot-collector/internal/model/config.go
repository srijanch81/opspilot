package model

import "fmt"

type Config struct {
	ServerPort    int      `json:"server_port"`
	AppName       string   `json:"app_name"`
	AppEnv        string   `json:"app_env"`
	KafkaBrokers  []string `json:"kafka_brokers"`
	Topic         string   `json:"kafka_topic"`
	FlushDuration int      `json:"flush_duration"`
	LogLevel      string   `json:"app_loglevel"`
}

func (c *Config) ValidateConfig() error {

	if c.Topic == "" {
		return fmt.Errorf("Validation error : kafka topic is required")
	}

	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("Validation error : kafka broker needed for event publish")
	}

	if c.FlushDuration <= 0 {
		return fmt.Errorf("Validation error : flush_duration must be > 0 (ms)")
	}

	return nil
}
