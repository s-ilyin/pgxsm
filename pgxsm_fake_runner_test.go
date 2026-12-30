package pgxsm_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxsm"
	"github.com/stretchr/testify/require"
)

// queuedQuery — снимок запроса из pgx.Batch для проверок в тестах.
type queuedQuery struct {
	SQL  string
	Args []any
}

// fakeRunner реализует pgxsm.BatchRunner без *Client — заодно проверяет,
// что массовые операции действительно отвязаны от конкретного клиента.
type fakeRunner struct {
	shards      []pgxsm.ShardID
	router      *pgxsm.Router
	names       map[pgxsm.ShardID]string
	concurrency int

	mu    sync.Mutex
	calls map[pgxsm.ShardID][][]queuedQuery

	// run позволяет тесту подменить выполнение батча на шарде.
	run func(ctx context.Context, shard pgxsm.ShardID, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error
}

func newFakeRunner(t *testing.T, shardNames ...string) *fakeRunner {
	t.Helper()
	if len(shardNames) == 0 {
		shardNames = []string{"shard-1"}
	}
	specs := make([]pgxsm.ShardSpec, len(shardNames))
	names := make(map[pgxsm.ShardID]string, len(shardNames))
	shards := make([]pgxsm.ShardID, len(shardNames))
	for i, name := range shardNames {
		id := pgxsm.ShardID(i)
		specs[i] = pgxsm.ShardSpec{ID: id, Name: name}
		names[id] = name
		shards[i] = id
	}
	router, err := pgxsm.NewRouterForTest(specs)
	require.NoError(t, err)

	return &fakeRunner{
		shards:      shards,
		router:      router,
		names:       names,
		concurrency: 4,
		calls:       make(map[pgxsm.ShardID][][]queuedQuery),
	}
}

func (f *fakeRunner) Shards() []pgxsm.ShardID {
	return append([]pgxsm.ShardID(nil), f.shards...)
}

func (f *fakeRunner) ShardForKey(prehash []byte) (pgxsm.ShardID, error) {
	return f.router.ShardForKey(prehash)
}

func (f *fakeRunner) ShardName(id pgxsm.ShardID) (string, error) {
	if name, ok := f.names[id]; ok {
		return name, nil
	}
	return "", errors.New("shard not found")
}

func (f *fakeRunner) shardFor(t *testing.T, key string) pgxsm.ShardID {
	t.Helper()
	id, err := f.router.ShardForKey([]byte(key))
	require.NoError(t, err)
	return id
}

// twoKeysForDifferentShards возвращает два ключа, которые rendezvous-роутер
// отправляет на разные шарды.
func (f *fakeRunner) twoKeysForDifferentShards(t *testing.T) (string, string) {
	t.Helper()
	require.GreaterOrEqual(t, len(f.shards), 2)
	firstID, err := f.router.ShardForKey([]byte("key-0"))
	require.NoError(t, err)
	for i := 1; ; i++ {
		key := "key-" + strconv.Itoa(i)
		id, err := f.router.ShardForKey([]byte(key))
		require.NoError(t, err)
		if id != firstID {
			return "key-0", key
		}
	}
}

func (f *fakeRunner) Concurrency() int { return f.concurrency }

func (f *fakeRunner) RunBatch(
	ctx context.Context,
	shard pgxsm.ShardID,
	build func(*pgx.Batch),
	consume func(pgx.BatchResults, int) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	build(batch)
	queries := make([]queuedQuery, len(batch.QueuedQueries))
	for i, q := range batch.QueuedQueries {
		queries[i] = queuedQuery{SQL: q.SQL, Args: q.Arguments}
	}

	f.mu.Lock()
	f.calls[shard] = append(f.calls[shard], queries)
	f.mu.Unlock()

	if f.run != nil {
		return f.run(ctx, shard, queries, consume)
	}
	return consume(&fakeBatchResults{results: make([]*fakeQueryResult, len(queries))}, len(queries))
}

func (f *fakeRunner) recorded() map[pgxsm.ShardID][][]queuedQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[pgxsm.ShardID][][]queuedQuery, len(f.calls))
	for shard, calls := range f.calls {
		out[shard] = append([][]queuedQuery(nil), calls...)
	}
	return out
}

type fakeQueryResult struct {
	tag  pgconn.CommandTag
	rows pgx.Rows
	err  error
}

// fakeBatchResults реализует pgx.BatchResults для тестов.
type fakeBatchResults struct {
	mu       sync.Mutex
	results  []*fakeQueryResult
	idx      int
	closeErr error
	closed   int
}

func (f *fakeBatchResults) next() (*fakeQueryResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.idx >= len(f.results) {
		return nil, errors.New("no more results in fake batch")
	}
	r := f.results[f.idx]
	f.idx++
	if r == nil {
		return &fakeQueryResult{}, nil
	}
	return r, nil
}

func (f *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	r, err := f.next()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	if r.err != nil {
		return pgconn.CommandTag{}, r.err
	}
	return r.tag, nil
}

func (f *fakeBatchResults) Query() (pgx.Rows, error) {
	r, err := f.next()
	if err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.rows, nil
}

func (f *fakeBatchResults) QueryRow() pgx.Row {
	return &mockRow{scanFunc: func(...any) error { return errors.New("QueryRow not implemented in fakeBatchResults") }}
}

func (f *fakeBatchResults) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return f.closeErr
}
