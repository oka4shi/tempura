package db

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"

	"github.com/oka4shi/tempura/backend/pkg/logger"
)

func Migrate(path string, config SensorAttributes) error {
	s, err := NewStore(path)
	if err != nil {
		logger.Panic("Failed to open a db: ", err)
	}
	defer func() {
		err = s.DB.Close()
		if err != nil {
			logger.Error("Failed to close a db: ", err)
		}
	}()

	// Create sensors table
	exists, err := isTableExists(s.DB, "sensors")
	if err != nil {
		return err
	}
	if !exists {
		if _, err := s.DB.Exec(`
		CREATE TABLE sensors (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			location TEXT NOT NULL
		);`); err != nil {
			return fmt.Errorf("failed to create sensors table: %w", err)
		}
		logger.Info("Created sensors table")
	}
	// Create sensor_data table
	exists2, err := isTableExists(s.DB, "data")
	if err != nil {
		return err
	}
	if !exists2 {
		if _, err := s.DB.Exec(`
		CREATE TABLE data (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			sensor_id INTEGER NOT NULL,
			timestamp INTEGER NOT NULL,
			FOREIGN KEY(sensor_id) REFERENCES sensors(id)
		);`); err != nil {
			return fmt.Errorf("failed to create data table: %w", err)
		}
		logger.Info("Created data table")
	}

	// Create sensor_data table
	exists1, err := isTableExists(s.DB, "sensor_attributes")
	if err != nil {
		return err
	}
	if !exists1 {
		if _, err := s.DB.Exec(`
		CREATE TABLE sensor_attributes (
			id TEXT NOT NULL PRIMARY KEY,
			name TEXT NOT NULL,
			unit TEXT NOT NULL
		);`); err != nil {
			return fmt.Errorf("failed to create sensor_attributes table: %w", err)
		}
		logger.Info("Created sensor_attributes table")
	}

	for _, attr := range config {
		var current = &SensorAttribute{}
		err = s.DB.QueryRow("SELECT id, name, unit FROM sensor_attributes WHERE id = ?", attr.ID).Scan(
			&current.ID, &current.Name, &current.Unit,
		)
		if err == sql.ErrNoRows {
			// Insert new attribute
			tx, err := s.DB.Begin()
			defer r(tx, &err)
			if err != nil {
				return err
			}

			_, err = tx.Exec("INSERT INTO sensor_attributes(id, name, unit) VALUES(?, ?, ?)", attr.ID, attr.Name, attr.Unit)
			if err != nil {
				return err
			}
			logger.Infof("Added new attribute to sensor_attributes: %s", attr.ID)

			// Add column to data table
			_, err = tx.Exec("ALTER TABLE data ADD COLUMN " + attr.ID + " REAL")
			if err != nil {
				return err
			}
			logger.Infof("Added new column to data table: %s", attr.ID)
			if err := tx.Commit(); err != nil {
				return err
			}

			continue
		} else if err != nil {
			return err
		}

		if current.Name != attr.Name || current.Unit != attr.Unit {
			// Update existing attribute
			_, err := s.DB.Exec("UPDATE sensor_attributes SET name = ?, unit = ? WHERE id = ?", attr.Name, attr.Unit, attr.ID)
			if err != nil {
				return err
			}
			logger.Infof("Updated attribute in sensor_attributes: %s", attr.ID)
		}
	}

	return nil
}

func isTableExists(db *sql.DB, tableName string) (bool, error) {
	var count int
	err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", tableName).Scan(&count)
	if err != nil {
		logger.Error(err)
		return false, err
	}
	logger.Infof("Checked existence of table %s: %t", tableName, count > 0)

	return count > 0, nil
}
