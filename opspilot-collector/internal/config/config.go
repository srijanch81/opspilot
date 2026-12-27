package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/model"
)

var EnvConfig model.Config

func ConfigLoader(filePath string) error {
	var (
		data []byte
		err  error
	)
	if data, err = os.ReadFile(filePath); err != nil {
		return fmt.Errorf("error while reading config for file path %v", err)
	}

	if err = json.Unmarshal(data, &EnvConfig); err != nil {
		return fmt.Errorf("error while loading struct for config %v", err)
	}
	return EnvConfig.ValidateConfig()
}
