//go:build pgxsm_integration

package pgxsm_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

const (
	envShard1DSN      = "PGXSM_SHARD_1_DSN"
	envShard2DSN      = "PGXSM_SHARD_2_DSN"
	envShard1SyncDSN  = "PGXSM_SHARD_1_SYNC_DSN"
	envShard1AsyncDSN = "PGXSM_SHARD_1_ASYNC_DSN"
	envShard2SyncDSN  = "PGXSM_SHARD_2_SYNC_DSN"
	envShard2AsyncDSN = "PGXSM_SHARD_2_ASYNC_DSN"

	shard1ID   = pgxsm.ShardID(0)
	shard2ID   = pgxsm.ShardID(1)
	shard1Name = "shard-1"
	shard2Name = "shard-2"
)

const (
	insertUserSQL     = `INSERT INTO users (id, name, age) VALUES ($1, $2, $3)`
	selectUserSQL     = `SELECT id, name, age FROM users WHERE id = $1`
	selectAllUsersSQL = `SELECT id, name, age FROM users ORDER BY id`
	updateUserSQL     = `UPDATE users SET name = $1, age = $2 WHERE id = $3`
)

var (
	errTestCallback = errors.New("test callback error")
	errTestScan     = errors.New("test scan error")
)

// testKey — тестовый ключ, реализующий pgxsm.Prehasher.
type testKey string

func (k testKey) Prehash() []byte { return []byte(k) }

// testUser — модель строки таблицы users.
type testUser struct {
	ID   testKey
	Name string
	Age  int
}

// testEnv — интеграционное окружение: клиент pgxsm и отдельные пулы для
// проверки данных напрямую в PostgreSQL.
//
// ВАЖНО: интеграционные тесты не используют t.Parallel(), потому что работают
// с общими таблицами users на шардах и очищают их через TRUNCATE.
type testEnv struct {
	client  *pgxsm.Client
	router  *pgxsm.Router
	config  pgxsm.Config
	pools   map[pgxsm.ShardID]*pgxpool.Pool
	byName  map[string]*pgxpool.Pool
	migrate map[string]bool
}

func newTestEnv(t *testing.T, opts ...pgxsm.ClientOption) *testEnv {
	t.Helper()

	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)

	return newTestEnvWithConfig(t, testConfig(dsn1, dsn2), opts...)
}

func newTestEnvWithConfig(t *testing.T, cfg pgxsm.Config, opts ...pgxsm.ClientOption) *testEnv {
	t.Helper()

	for _, shard := range cfg.Shards {
		switch shard.ID {
		case shard1ID:
			ensureMigrations(t, shard.MasterDSN, "pg_shard_1.sql")
		case shard2ID:
			ensureMigrations(t, shard.MasterDSN, "pg_shard_2.sql")
		}
	}

	ctx := t.Context()
	clientOpts := append([]pgxsm.ClientOption{
		pgxsm.WithConcurrency(4),
		pgxsm.WithBatchTx(true),
	}, opts...)

	client, err := pgxsm.New(ctx, cfg, clientOpts...)
	require.NoError(t, err)

	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.Shutdown(shutdownCtx); err != nil {
			t.Errorf("pgxsm shutdown: %v", err)
		}
	})

	router, err := pgxsm.NewRouter(cfg.Shards)
	require.NoError(t, err)

	pools := make(map[pgxsm.ShardID]*pgxpool.Pool, len(cfg.Shards))
	byName := make(map[string]*pgxpool.Pool, len(cfg.Shards))
	for _, shard := range cfg.Shards {
		pool, err := pgxpool.New(ctx, shard.MasterDSN)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		require.NoError(t, pool.Ping(ctx))
		pools[shard.ID] = pool
		byName[shard.Name] = pool
	}

	return &testEnv{
		client:  client,
		router:  router,
		config:  cfg,
		pools:   pools,
		byName:  byName,
		migrate: map[string]bool{},
	}
}

// testConfig собирает конфигурацию из двух шардов.
// DSN реплик берутся из окружения, а если не заданы — совпадают с мастером:
// это проверяет создание пулов ролей и маршрутизацию без отдельного standby.
func testConfig(dsn1, dsn2 string) pgxsm.Config {
	return testConfigWithRoles(
		dsn1,
		envOrDefault(envShard1SyncDSN, dsn1),
		envOrDefault(envShard1AsyncDSN, dsn1),
		dsn2,
		envOrDefault(envShard2SyncDSN, dsn2),
		envOrDefault(envShard2AsyncDSN, dsn2),
	)
}

func testConfigWithRoles(master1, sync1, async1, master2, sync2, async2 string) pgxsm.Config {
	return pgxsm.Config{
		Shards: []pgxsm.ShardSpec{
			{
				ID:        shard1ID,
				Name:      shard1Name,
				MasterDSN: master1,
				SyncDSN:   sync1,
				AsyncDSN:  async1,
			},
			{
				ID:        shard2ID,
				Name:      shard2Name,
				MasterDSN: master2,
				SyncDSN:   sync2,
				AsyncDSN:  async2,
			},
		},
	}
}

func requireEnv(t *testing.T, key string) string {
	t.Helper()

	dsn := os.Getenv(key)
	require.NotEmptyf(t, dsn, "environment variable %s is required for integration tests", key)
	return dsn
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// readOnlyDSN возвращает DSN, в котором все сессии по умолчанию открываются
// в режиме read-only. Так в интеграционных тестах имитируется реплика:
// запись через такой DSN падает с SQLSTATE 25006, а чтение работает.
func readOnlyDSN(t *testing.T, dsn string) string {
	t.Helper()

	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.NotEmpty(t, u.Scheme, "DSN must be a URL")

	q := u.Query()
	q.Set("options", "-c default_transaction_read_only=on")
	u.RawQuery = q.Encode()
	return u.String()
}

func testRouter(t *testing.T) *pgxsm.Router {
	t.Helper()

	r, err := pgxsm.NewRouter([]pgxsm.ShardSpec{
		{ID: shard1ID, Name: shard1Name},
		{ID: shard2ID, Name: shard2Name},
	})
	require.NoError(t, err)
	return r
}

func shardForKey(t *testing.T, key testKey) pgxsm.ShardID {
	t.Helper()

	id, err := testRouter(t).ShardForKey(key.Prehash())
	require.NoError(t, err)
	return id
}

// keysForShard подбирает n ключей, попадающих в указанный шард по
// rendezvous-маршрутизации.
func keysForShard(t *testing.T, prefix string, shard pgxsm.ShardID, n int) []testKey {
	t.Helper()

	r := testRouter(t)
	keys := make([]testKey, 0, n)
	for i := 0; len(keys) < n; i++ {
		key := testKey(fmt.Sprintf("%s-%d", prefix, i))
		id, err := r.ShardForKey(key.Prehash())
		require.NoError(t, err)
		if id == shard {
			keys = append(keys, key)
		}
	}
	return keys
}

// usersForShard создаёт n пользователей, попадающих в указанный шард.
func usersForShard(t *testing.T, prefix string, shard pgxsm.ShardID, n int) []testUser {
	t.Helper()

	keys := keysForShard(t, prefix, shard, n)
	users := make([]testUser, len(keys))
	for i, key := range keys {
		users[i] = testUser{
			ID:   key,
			Name: "name-" + string(key),
			Age:  i + 20,
		}
	}
	return users
}

var (
	migrateMu sync.Mutex
	migrated  = map[string]bool{}
)

// ensureMigrations применяет SQL-файл миграции один раз на DSN в рамках
// тестового процесса. Файлы идемпотентны (IF NOT EXISTS).
func ensureMigrations(t *testing.T, dsn, file string) {
	t.Helper()

	migrateMu.Lock()
	defer migrateMu.Unlock()

	key := dsn + "|" + file
	if migrated[key] {
		return
	}

	ctx := t.Context()
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = conn.Close(ctx) }()

	sqlBytes, err := fs.ReadFile(os.DirFS("migrations"), file)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, string(sqlBytes))
	require.NoError(t, err)

	migrated[key] = true
}

// reset очищает таблицы перед сабтестом и повторно после него.
func (e *testEnv) reset(t *testing.T) {
	t.Helper()

	e.truncateAll(t)
	t.Cleanup(func() { e.truncateAll(t) })
}

func (e *testEnv) truncateAll(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, pool := range e.pools {
		_, err := pool.Exec(ctx, `TRUNCATE TABLE users CASCADE`)
		require.NoError(t, err)
	}
}

func (e *testEnv) poolFor(t *testing.T, shard pgxsm.ShardID) *pgxpool.Pool {
	t.Helper()

	pool, ok := e.pools[shard]
	require.Truef(t, ok, "no verification pool for shard %d", shard)
	return pool
}

func (e *testEnv) insert(t *testing.T, shard pgxsm.ShardID, users ...testUser) {
	t.Helper()

	pool := e.poolFor(t, shard)
	for _, u := range users {
		_, err := pool.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
	}
}

// count возвращает число строк в шарде: всех, если ids не переданы,
// или только с указанными id.
func (e *testEnv) count(t *testing.T, shard pgxsm.ShardID, ids ...testKey) int {
	t.Helper()

	pool := e.poolFor(t, shard)
	var (
		count int
		err   error
	)
	if len(ids) == 0 {
		err = pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM users`).Scan(&count)
	} else {
		raw := make([]string, len(ids))
		for i, id := range ids {
			raw[i] = string(id)
		}
		err = pool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM users WHERE id::text = ANY($1)`, raw).Scan(&count)
	}
	require.NoError(t, err)
	return count
}

func (e *testEnv) totalUsers(t *testing.T) int {
	t.Helper()

	total := 0
	for shard := range e.pools {
		total += e.count(t, shard)
	}
	return total
}

func (e *testEnv) getUser(t *testing.T, shard pgxsm.ShardID, id testKey) (testUser, error) {
	t.Helper()

	pool := e.poolFor(t, shard)
	var (
		rawID string
		u     testUser
	)
	err := pool.QueryRow(t.Context(), selectUserSQL, string(id)).
		Scan(&rawID, &u.Name, &u.Age)
	if err != nil {
		return testUser{}, err
	}
	u.ID = testKey(rawID)
	return u, nil
}

func (e *testEnv) mustGetUser(t *testing.T, shard pgxsm.ShardID, id testKey) testUser {
	t.Helper()

	u, err := e.getUser(t, shard, id)
	require.NoError(t, err)
	return u
}

func (e *testEnv) assertUserAbsent(t *testing.T, shard pgxsm.ShardID, id testKey) {
	t.Helper()

	_, err := e.getUser(t, shard, id)
	require.ErrorIs(t, err, pgx.ErrNoRows)
}

// scanTestUsers вычитывает строки users из результата запроса.
func scanTestUsers(t *testing.T, rows pgx.Rows) []testUser {
	t.Helper()
	defer rows.Close()

	var users []testUser
	for rows.Next() {
		var (
			rawID string
			u     testUser
		)
		require.NoError(t, rows.Scan(&rawID, &u.Name, &u.Age))
		u.ID = testKey(rawID)
		users = append(users, u)
	}
	require.NoError(t, rows.Err())
	return users
}

// slowSQL возвращает SQL, который выполняется на сервере заданное число секунд
// и возвращает одну строку. Используется для имитации долгих запросов.
func slowSQL(seconds float64) string {
	return fmt.Sprintf(`SELECT 1 FROM pg_sleep(%g)`, seconds)
}

// slowExecSQL — вариант slowSQL для Exec: возвращаемое значение не требуется.
func slowExecSQL(seconds float64) string {
	return fmt.Sprintf(`SELECT pg_sleep(%g)`, seconds)
}
