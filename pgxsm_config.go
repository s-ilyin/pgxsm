package pgxsm

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"go.yaml.in/yaml/v3"
)

// ShardSpec описывает логический шард в конфигурации: неизменяемый ID,
// логическое имя для rendezvous-маршрутизации и DSN его ролей.
//
// MasterDSN — мастер (primary), обязателен. SyncDSN и AsyncDSN — опциональные
// адреса синхронной и асинхронной реплик. Если DSN роли не задан, роль
// считается недоступной для этого шарда (без автоматического fallback на мастер).
type ShardSpec struct {
	ID        ShardID `yaml:"id"`
	Name      string  `yaml:"name"`
	MasterDSN string  `yaml:"master_dsn"`
	SyncDSN   string  `yaml:"sync_dsn,omitempty"`
	AsyncDSN  string  `yaml:"async_dsn,omitempty"`
}

// dsnResolve возвращает DSN роли или пустую строку, если роль не настроена.
func (s ShardSpec) dsnResolve(role ClusterRole) string {
	switch role {
	case RoleMaster:
		return s.MasterDSN
	case RoleSync:
		return s.SyncDSN
	case RoleAsync:
		return s.AsyncDSN
	default:
		return ""
	}
}

// Config — конфигурация шардированного клиента pgxsm.
type Config struct {
	Shards []ShardSpec `yaml:"shards"`
}

// clone возвращает глубокую копию конфигурации (включая срез Shards), чтобы
// клиент не зависел от последующих изменений исходной структуры.
func (c Config) clone() Config {
	cp := c
	cp.Shards = append([]ShardSpec(nil), c.Shards...)
	return cp
}

// LoadConfig читает YAML-конфигурацию из r и валидирует её.
// Неизвестные поля приводят к ошибке декодирования.
func LoadConfig(r io.Reader) (Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// LoadConfigFile открывает файл, читает и валидирует YAML-конфигурацию.
//
//nolint:gosec // путь к файлу конфигурации задаёт вызывающий код.
func LoadConfigFile(filename string) (Config, error) {
	f, err := os.Open(filename)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer func() { _ = f.Close() }()
	return LoadConfig(f)
}

// Validate проверяет конфигурацию. Метод не изменяет конфиг, поэтому
// используется value receiver.
func (c Config) Validate() error {
	if len(c.Shards) == 0 {
		return errors.New("at least one shard required")
	}

	shardIDs := make(map[ShardID]bool, len(c.Shards))
	shardNames := make(map[string]bool, len(c.Shards))
	for i, sh := range c.Shards {
		if strings.TrimSpace(sh.Name) == "" {
			return fmt.Errorf("shard[%d] name empty", i)
		}
		if !validShardName(sh.Name) {
			return fmt.Errorf(
				"shard[%d] name %q must contain only ASCII letters, digits, '.', '_' or '-'",
				i,
				sh.Name,
			)
		}
		if shardNames[sh.Name] {
			return fmt.Errorf("duplicate shard name %q", sh.Name)
		}
		shardNames[sh.Name] = true
		if shardIDs[sh.ID] {
			return fmt.Errorf("duplicate shard id %d", sh.ID)
		}
		shardIDs[sh.ID] = true
		if strings.TrimSpace(sh.MasterDSN) == "" {
			return fmt.Errorf("shard %q DSN empty", sh.Name)
		}
		for _, r := range []struct {
			role ClusterRole
			dsn  string
		}{
			{role: RoleSync, dsn: sh.SyncDSN},
			{role: RoleAsync, dsn: sh.AsyncDSN},
		} {
			if r.dsn != "" && strings.TrimSpace(r.dsn) == "" {
				return fmt.Errorf("shard %q %s DSN empty", sh.Name, r.role)
			}
		}
	}
	return nil
}

// validShardName проверяет, что логическое имя шарда состоит из безопасных
// ASCII-символов и не содержит пробелов. Имя участвует в rendezvous-хеше
// ровно в том виде, в котором задано в конфиге.
func validShardName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}
