package config

import (
	"testing"

	"github.com/autalipovdaryn/marketflow/internal/domain"
)

const (
	databaseURL   = "postgres://test:test@localhost:5432/testdb"
	redisAddr     = "localhost:6379"
	simulatorMode = "simulator"
	emulatorMode  = "emulator"
)

func TestLoad_DefaultMode(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", "")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)
	t.Setenv("EMULATOR_RATE", "")
	t.Setenv("EMULATOR_PAIRS", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Mode != simulatorMode {
		t.Errorf("got mode: %s; want: %s", cfg.Mode, simulatorMode)
	}

	if cfg.DatabaseURL != databaseURL {
		t.Errorf("got DATABASE_URL : %s; want: %s", cfg.DatabaseURL, databaseURL)
	}

	if cfg.RedisAddr != redisAddr {
		t.Errorf("got REDIS_ADDR: %s; want: %s", cfg.RedisAddr, redisAddr)
	}

	if cfg.Emulator != nil {
		t.Errorf("got emulator config %+v; want nil", cfg.Emulator)
	}
}

func TestLoad_SimulatorMode(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", simulatorMode)
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)
	t.Setenv("EMULATOR_RATE", "")
	t.Setenv("EMULATOR_PAIRS", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Mode != simulatorMode {
		t.Errorf("got mode: %s; want: %s", cfg.Mode, simulatorMode)
	}

	if cfg.DatabaseURL != databaseURL {
		t.Errorf("got DATABASE_URL : %s; want: %s", cfg.DatabaseURL, databaseURL)
	}

	if cfg.RedisAddr != redisAddr {
		t.Errorf("got REDIS_ADDR: %s; want: %s", cfg.RedisAddr, redisAddr)
	}
}

func TestLoad_EmulatorMode(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "1000")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Mode != emulatorMode {
		t.Errorf("got mode: %s; want: %s", cfg.Mode, emulatorMode)
	}

	if cfg.DatabaseURL != databaseURL {
		t.Errorf("got DATABASE_URL : %s; want: %s", cfg.DatabaseURL, databaseURL)
	}

	if cfg.RedisAddr != redisAddr {
		t.Errorf("got REDIS_ADDR: %s; want: %s", cfg.RedisAddr, redisAddr)
	}

	if cfg.Emulator == nil {
		t.Fatal("emulator config is nil")
	}

	if cfg.Emulator.Rate != 1000 {
		t.Errorf("got EMULATOR_RATE: %d; want: 1000", cfg.Emulator.Rate)
	}

	if len(cfg.Emulator.Pairs) != 2 {
		t.Errorf("got len EMULATOR_PAIRS: %d; want: 2", len(cfg.Emulator.Pairs))
	}
}

func TestLoad_EmulatorMode_MissingRate(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "invalid EMULATOR_RATE" {
		t.Fatal("did not return error or return wrong error")
	}
}

func TestLoad_EmulatorMode_InvalidRate(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "abc")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "invalid EMULATOR_RATE" {
		t.Fatal("did not return error or return wrong error")
	}
}

func TestLoad_EmulatorMode_ZeroRate(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "0")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "EMULATOR_RATE must be greater than zero" {
		t.Fatal("did not return error or return wrong error")
	}
}

func TestLoad_EmulatorMode_MissingPairs(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "1000")
	t.Setenv("EMULATOR_PAIRS", "")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "EMULATOR_PAIRS is empty" {
		t.Fatal("did not return error or return wrong error")
	}
}

func TestLoad_EmulatorMode_ParsesPairs(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "1000")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT, ETHUSDT ,SOLUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Mode != emulatorMode {
		t.Errorf("got mode: %s; want: %s", cfg.Mode, emulatorMode)
	}

	if cfg.DatabaseURL != databaseURL {
		t.Errorf("got DATABASE_URL : %s; want: %s", cfg.DatabaseURL, databaseURL)
	}

	if cfg.RedisAddr != redisAddr {
		t.Errorf("got REDIS_ADDR: %s; want: %s", cfg.RedisAddr, redisAddr)
	}

	if cfg.Emulator == nil {
		t.Fatal("emulator config is nil")
	}

	if cfg.Emulator.Rate != 1000 {
		t.Errorf("got EMULATOR_RATE: %d; want: 1000", cfg.Emulator.Rate)
	}

	expected := []domain.Pair{"BTCUSDT", "ETHUSDT", "SOLUSDT"}

	if len(cfg.Emulator.Pairs) != len(expected) {
		t.Errorf("got len EMULATOR_PAIRS: %d; want: 3", len(cfg.Emulator.Pairs))
	}

	for i := range cfg.Emulator.Pairs {
		if cfg.Emulator.Pairs[i] != expected[i] {
			t.Errorf("got pair: %s; want: %s", cfg.Emulator.Pairs[i], expected[i])
		}
	}
}

func TestLoad_EmulatorMode_ParsesPairs_EmptyPair(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", emulatorMode)
	t.Setenv("EMULATOR_RATE", "1000")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "EMULATOR_PAIRS contains empty pair" {
		t.Fatal("did not return error or return wrong error")
	}
}

func TestLoad_InvalidMode(t *testing.T) {
	t.Setenv("MARKETFLOW_MODE", "invalidMode")
	t.Setenv("EMULATOR_RATE", "1000")
	t.Setenv("EMULATOR_PAIRS", "BTCUSDT,ETHUSDT")
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("REDIS_ADDR", redisAddr)

	_, err := Load()
	if err == nil {
		t.Fatal("expected error; got nil")
	}
	if err.Error() != "invalid MARKETFLOW_MODE" {
		t.Fatal("did not return error or return wrong error")
	}
}
