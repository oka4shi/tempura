package main

import (
	"encoding/json"
	"os"

	"github.com/oka4shi/tempura/backend/internal/db"
	"github.com/oka4shi/tempura/backend/pkg/logger"
)

func main() {
	configPath := os.Getenv("TEMPURA_CONFIG_PATH")
	if configPath == "" {
		configPath = "./attributes.json"
	}

	dbPath := os.Getenv("TEMPURA_DB_PATH")
	if dbPath == "" {
		dbPath = "./data.db"
	}

	config, err := loadJSONFile[db.SensorAttributes](configPath)
	if err != nil {
		logger.Panicf("failed to load config: %v", err)
	}

	if err := db.Migrate(dbPath, config); err != nil {
		logger.Panicf("migrate error: %v", err)
	}
}

func loadJSONFile[T any](path string) (T, error) {
	var v T
	data, err := os.ReadFile(path)
	if err != nil {
		return v, err
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return v, err
	}
	return v, nil
}
