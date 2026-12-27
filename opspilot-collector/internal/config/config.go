package config

import (
	"bytes"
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

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // typo'd keys fail loudly instead of being ignored
	if err = dec.Decode(&EnvConfig); err != nil {
		return fmt.Errorf("error while loading struct for config %w", err)
	}
	return EnvConfig.ValidateConfig()
}
