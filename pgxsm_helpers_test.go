package pgxsm_test

import (
	"testing"

	"github.com/s-ilyin/pgxsm"
	"github.com/s-ilyin/pgxsm/mocks"
)

type testPrehasher []byte

func (k testPrehasher) Prehash() []byte { return k }

type clientMock struct {
	*pgxsm.Client
	config             *pgxsm.Config
	poolMock           *mocks.PoolMock
	connMock           *mocks.ConnMock
	wrapPoolMock       *mocks.WrapPoolMock
	pgxTxMock          *mocks.PgxTxMock
	pgxBatchResultMock *mocks.PgxBatchResultsMock
	pgxRowMock         *mocks.PgxRowMock
	pgxRowsMock        *mocks.PgxRowsMock
}

func (cm *clientMock) setBatchTx(enabled bool) {
	pgxsm.SetBatchTxForTest(cm.Client, enabled)
}

func testConfig() *pgxsm.Config {
	return &pgxsm.Config{
		Shards: []pgxsm.ShardSpec{
			{
				ID:        0,
				Name:      "shard-1",
				MasterDSN: "postgres://localhost:5432/db1",
				SyncDSN:   "postgres://localhost:5433/db1",
				AsyncDSN:  "postgres://localhost:5434/db1",
			},
			{
				ID:        1,
				Name:      "shard-2",
				MasterDSN: "postgres://localhost:5432/db2",
				SyncDSN:   "postgres://localhost:5433/db2",
				AsyncDSN:  "postgres://localhost:5434/db2",
			},
			{
				ID:        2,
				Name:      "shard-3",
				MasterDSN: "postgres://localhost:5432/db3",
				SyncDSN:   "postgres://localhost:5433/db3",
				AsyncDSN:  "postgres://localhost:5434/db3",
			},
			{
				ID:        3,
				Name:      "shard-4",
				MasterDSN: "postgres://localhost:5432/db4",
				SyncDSN:   "postgres://localhost:5433/db4",
				AsyncDSN:  "postgres://localhost:5434/db4",
			},
		},
	}
}

func clientMocks(t *testing.T) *clientMock {
	t.Helper()

	var (
		poolMock           = mocks.NewPoolMock(t)
		connMock           = mocks.NewConnMock(t)
		wrapPoolMock       = mocks.NewWrapPoolMock(t)
		pgxTxMock          = mocks.NewPgxTxMock(t)
		pgxBatchResultMock = mocks.NewPgxBatchResultsMock(t)
		pgxRowMock         = mocks.NewPgxRowMock(t)
		pgxRowsMock        = mocks.NewPgxRowsMock(t)
	)
	cfg := testConfig()
	client := pgxsm.NewTestClient(*cfg, wrapPoolMock)

	return &clientMock{
		Client:             client,
		config:             cfg,
		wrapPoolMock:       wrapPoolMock,
		poolMock:           poolMock,
		connMock:           connMock,
		pgxTxMock:          pgxTxMock,
		pgxBatchResultMock: pgxBatchResultMock,
		pgxRowMock:         pgxRowMock,
		pgxRowsMock:        pgxRowsMock,
	}
}

type mockRow struct {
	scanFunc func(dest ...any) error
}

func (m *mockRow) Scan(dest ...any) error {
	if m.scanFunc != nil {
		return m.scanFunc(dest...)
	}
	return nil
}
