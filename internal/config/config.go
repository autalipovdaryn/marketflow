package config

import (
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

type Config struct {
	DatabaseURL string
	RedisAddr   string
	Mode        string

	Emulator *EmulatorConfig
}

func Load() (*Config, error) {
	databaseURL, err := loadDatabaseURL()
	if err != nil {
		return nil, err
	}

	redisAddr, err := loadRedisAddr()
	if err != nil {
		return nil, err
	}

	mode, err := loadMode()
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		DatabaseURL: databaseURL,
		RedisAddr:   redisAddr,
		Mode:        mode,
	}

	if mode == "emulator" {
		emulatorCfg, err := loadEmulatorConfig()
		if err != nil {
			return nil, err
		}

		cfg.Emulator = emulatorCfg
	}

	return cfg, nil
}

type EmulatorConfig struct {
	Rate  int
	Pairs []domain.Pair
}

func loadDatabaseURL() (string, error) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return "", errors.New("DATABASE_URL is not set")
	}

	return databaseURL, nil
}

func loadRedisAddr() (string, error) {
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		return "", errors.New("REDIS_ADDR is not set")
	}
	return redisAddr, nil
}

func loadMode() (string, error) {
	mode := strings.TrimSpace(os.Getenv("MARKETFLOW_MODE"))

	if mode == "" {
		return "simulator", nil
	}

	switch mode {
	case "simulator", "emulator":
		return mode, nil
	default:
		return "", errors.New("invalid MARKETFLOW_MODE")
	}
}

func loadEmulatorConfig() (*EmulatorConfig, error) {
	emulatorRateString := os.Getenv("EMULATOR_RATE")
	emulatorRate, err := strconv.Atoi(emulatorRateString)
	if err != nil {
		return nil, errors.New("invalid EMULATOR_RATE")
	}

	if emulatorRate <= 0 {
		return nil, errors.New("EMULATOR_RATE must be greater than zero")
	}

	emulatorPairsString := os.Getenv("EMULATOR_PAIRS")
	if strings.TrimSpace(emulatorPairsString) == "" {
		return nil, errors.New("EMULATOR_PAIRS is empty")
	}
	emulatorPairs, err := parsePairs(emulatorPairsString)
	if err != nil {
		return nil, err
	}

	emulatorCfg := &EmulatorConfig{
		Rate:  emulatorRate,
		Pairs: emulatorPairs,
	}

	return emulatorCfg, nil
}

func parsePairs(emulatorPairsString string) ([]domain.Pair, error) {
	emulatorPairs := make([]domain.Pair, 0)

	for _, pair := range strings.Split(emulatorPairsString, ",") {
		pair = strings.TrimSpace(pair)

		if pair == "" {
			return nil, errors.New("EMULATOR_PAIRS contains empty pair")
		}

		emulatorPairs = append(emulatorPairs, domain.Pair(pair))
	}

	if len(emulatorPairs) == 0 {
		return nil, errors.New("EMULATOR_PAIRS is empty")
	}

	return emulatorPairs, nil
}
