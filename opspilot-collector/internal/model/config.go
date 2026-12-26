package model

type Config struct {
	ServerPort   int      `json:"server_port"`
	AppName      string   `json:"app_name"`
	AppEnv       string   `json:"app_env"`
	KafkaBrokers []string `json:"kafka_brokers"`
	Topic        string   `json:"kafka_topic"`
	LogLevel     string   `json:"app_loglevel"`
}
