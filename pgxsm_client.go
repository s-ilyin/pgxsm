package pgxsm

import (
	"context"
	"errors"
	"fmt"
	"runtime"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Убеждаемся на этапе компиляции, что *Client реализует публичные интерфейсы.
var (
	_ BatchRunner = (*Client)(nil)
	_ Sharder     = (*Client)(nil)
	_ pgx.Tx      = (*wrapTx)(nil)
)

// Client — основной маршрутизатор запросов по шардам.
type Client struct {
	config      *Config
	router      *Router
	shardNames  map[ShardID]string
	wrapPool    WrapPool
	poolOpts    []PoolOption
	concurrency int
	batchTx     bool
	observer    Observer
	role        ClusterRole

	// lifecycle хранит состояние open/draining/closed, счётчик in-flight
	// операций и каналы синхронизации Shutdown.
	// Указатель разделяется всеми role-bound представлениями *Client,
	// созданными через WithRole: они используют общие пулы и lifecycle.
	lifecycle *clientLifecycle
}

// ClientOption — функциональная опция для клиента.
type ClientOption func(*Client)

// WithConcurrency устанавливает максимальное число одновременно обрабатываемых
// шардов в массовых операциях. Значения <= 0 игнорируются.
func WithConcurrency(n int) ClientOption {
	return func(c *Client) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithBatchTx включает выполнение батча в транзакции на каждом шарде.
func WithBatchTx(enabled bool) ClientOption {
	return func(c *Client) {
		c.batchTx = enabled
	}
}

// WithPoolOptions передаёт настройки пула в клиент.
func WithPoolOptions(opts ...PoolOption) ClientOption {
	return func(c *Client) {
		c.poolOpts = append(c.poolOpts, opts...)
	}
}

// DefaultConcurrency возвращает число одновременных шардов по умолчанию.
func DefaultConcurrency(shards int) int {
	gmp := runtime.GOMAXPROCS(0) // учитывает cgroup limits
	want := min(max(gmp*2, 4), 8)
	if shards < want {
		return shards
	}
	return want
}

// New создаёт новый клиент с заданным конфигом и опциями.
// Конфиг передаётся по значению и глубоко копируется (включая срез Shards),
// поэтому последующие изменения исходной структуры не влияют на клиент.
func New(ctx context.Context, cfg Config, opts ...ClientOption) (*Client, error) {
	cfg = cfg.clone()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	router, err := NewRouter(cfg.Shards)
	if err != nil {
		return nil, err
	}

	shardNames := make(map[ShardID]string, len(cfg.Shards))
	for _, shard := range cfg.Shards {
		shardNames[shard.ID] = shard.Name
	}

	c := &Client{
		config:      &cfg,
		router:      router,
		shardNames:  shardNames,
		concurrency: DefaultConcurrency(len(cfg.Shards)),
		batchTx:     true,
		poolOpts:    []PoolOption{},
		lifecycle:   &clientLifecycle{},
	}
	for _, opt := range opts {
		opt(c)
	}
	wrapPool, err := newPool(ctx, &cfg, c.poolOpts...)
	if err != nil {
		return nil, err
	}
	c.wrapPool = wrapPool

	return c, nil
}

// Stats возвращает статистику пулов роли этого представления *Client по шардам.
// Для корневого клиента это RoleMaster; для представления из WithRole —
// выбранная роль. Для статистики конкретной роли используйте StatsForRole.
func (c *Client) Stats() map[ShardID]*pgxpool.Stat {
	return c.StatsForRole(c.role)
}

// StatsForRole возвращает статистику пулов указанной роли по шардам.
// Для неизвестной роли или при отсутствии пулов возвращает пустую map.
func (c *Client) StatsForRole(role ClusterRole) map[ShardID]*pgxpool.Stat {
	if c.wrapPool == nil || !role.valid() {
		return map[ShardID]*pgxpool.Stat{}
	}
	return c.wrapPool.StatsForRole(role)
}

// ---- Вспомогательные методы ----

// shardSpec возвращает описание шарда по ID.
func (c *Client) shardSpec(shardID ShardID) (ShardSpec, error) {
	if c.config == nil {
		return ShardSpec{}, fmt.Errorf("shard %s not found", shardID)
	}
	for _, shard := range c.config.Shards {
		if shard.ID == shardID {
			return shard, nil
		}
	}
	return ShardSpec{}, fmt.Errorf("shard %s not found", shardID)
}

// shardNameOrID возвращает логическое имя шарда или его ID, если имя неизвестно.
func (c *Client) shardNameOrID(shardID ShardID) string {
	if name, ok := c.shardNames[shardID]; ok && name != "" {
		return name
	}
	return shardID.String()
}

// shardTargetForRole возвращает описание шарда и пул указанной роли.
func (c *Client) shardTargetForRole(
	shardID ShardID,
	role ClusterRole,
) (ShardSpec, Pool, error) {
	// Во время draining/closed клиента не создаём новые объекты Shard:
	// вызывающий должен получить ErrClientClosed, а не ошибку пула/резолва.
	if err := c.ensureOpen(); err != nil {
		return ShardSpec{}, nil, err
	}
	spec, err := c.shardSpec(shardID)
	if err != nil {
		return ShardSpec{}, nil, err
	}
	pool, err := c.wrapPool.GetPool(shardID, role)
	if err != nil {
		return ShardSpec{}, nil, err
	}
	return spec, pool, nil
}

// shardTarget возвращает описание шарда и пул роли этого клиента.
func (c *Client) shardTarget(shardID ShardID) (ShardSpec, Pool, error) {
	return c.shardTargetForRole(shardID, c.role)
}

// getPoolByShard возвращает пул шарда на роли этого клиента.
func (c *Client) getPoolByShard(shardID ShardID) (Pool, error) {
	_, pool, err := c.shardTarget(shardID)
	if err != nil {
		return nil, err
	}
	return pool, nil
}

// resolveKeyForRole вычисляет ID шарда по ключу и создаёт API шарда для указанной роли.
func (c *Client) resolveKeyForRole(key Prehasher, role ClusterRole) (*Shard, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	if key == nil {
		return nil, errors.New("prehasher key is nil")
	}
	shardID, err := c.router.ShardForKey(key.Prehash())
	if err != nil {
		return nil, err
	}
	return c.resolveIDForRole(shardID, role)
}
