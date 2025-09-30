package db

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	_ "github.com/mattn/go-sqlite3"

	"github.com/oka4shi/tempura/backend/pkg/logger"
)

type Store struct {
	DB *sql.DB
}

type dbStruct struct {
	Date int
	Temp float64
	HR   float64
}

type Data struct {
	Date []int
	Temp []float64
	HR   []float64
}

var sensors = strings.Split(os.Getenv("TEMPURA_SENSORS"), ",")

var (
	ErrCreateTable   = errors.New("DB: Failed to create table")
	ErrAlreadyExist  = errors.New("DB: A datum is exist for that date")
	ErrInvalidTarget = errors.New("DB: target table is invalid")
	ErrNotFound      = errors.New("DB: Not found")
)

type TrashScanner struct{}

func (TrashScanner) Scan(interface{}) error {
	return nil
}

// ensure that the transaction is rolled back even if a panic occurs
func r(tx *sql.Tx, errOut *error) {
	if p := recover(); p != nil {
		*errOut = fmt.Errorf("Panic occurred!: %v", p)
		if err := tx.Rollback(); err != nil {
			logger.Error(err)
		}
	}
}

func NewStore(path string) (*Store, error) {
	db_, err := sql.Open("sqlite3", path)
	if err != nil {
		logger.Error(err)
		return nil, err
	}
	return &Store{db_}, nil
}
