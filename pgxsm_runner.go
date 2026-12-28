package pgxsm

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Sharder — метаданные шардирования, необходимые массовым операциям.
type Sharder interface {
	// Shards возвращает список ID всех шардов.
	Shards() []ShardID
	// ShardForKey возвращает ID шарда-владельца для prehash ключа.
	ShardForKey(prehash []byte) (ShardID, error)
}

// BatchRunner — исполнитель батчей по шардам.
// Его реализует *Client; репозитории могут принимать этот интерфейс
// (или собственный интерфейс с таким же набором методов), не завися от *Client.
type BatchRunner interface {
	Sharder
	// Concurrency возвращает максимальное число одновременно обрабатываемых шардов.
	Concurrency() int
	// RunBatch выполняет батч на одном шарде: получает соединение, при необходимости
	// открывает транзакцию, отправляет батч и передаёт результаты в consume.
	// build и consume вызываются один раз за запуск.
	RunBatch(
		ctx context.Context,
		shard ShardID,
		build func(*pgx.Batch),
		consume func(br pgx.BatchResults, batchLen int) error,
	) error
}

// shardNamer — необязательный интерфейс BatchRunner, позволяющий получить
// логическое имя шарда для текста ошибок и метаданных. *Client его реализует.
type shardNamer interface {
	ShardName(id ShardID) (string, error)
}

// shardNameOf возвращает имя шарда для BatchRunner или его ID, если имя недоступно.
func shardNameOf(db BatchRunner, shardID ShardID) string {
	if namer, ok := db.(shardNamer); ok {
		if name, err := namer.ShardName(shardID); err == nil && name != "" {
			return name
		}
	}
	return shardID.String()
}

// Shards возвращает отсортированный список ID всех шардов.
func (c *Client) Shards() []ShardID {
	if c.router == nil {
		return nil
	}
	return c.router.Shards()
}

// ShardForKey возвращает ID шарда-владельца для prehash ключа по
// rendezvous-маршрутизации.
func (c *Client) ShardForKey(prehash []byte) (ShardID, error) {
	if c.router == nil {
		return 0, errors.New("no shards")
	}
	return c.router.ShardForKey(prehash)
}

// ShardName возвращает логическое имя шарда по его ID.
func (c *Client) ShardName(shardID ShardID) (string, error) {
	if name, ok := c.shardNames[shardID]; ok && name != "" {
		return name, nil
	}
	return "", fmt.Errorf("shard %s not found", shardID)
}

// RunBatch реализует BatchRunner и выполняет батч на роли этого клиента.
// Для корневого *Client это RoleMaster; для представления из WithRole — его роль.
func (c *Client) RunBatch(
	ctx context.Context,
	shard ShardID,
	build func(*pgx.Batch),
	consume func(br pgx.BatchResults, batchLen int) error,
) error {
	return c.runBatch(ctx, shard, c.role, build, consume)
}

// runBatch выполняет батч на указанном шарде и роли: при необходимости
// открывает транзакцию, отправляет батч и передаёт результаты в consume.
func (c *Client) runBatch(
	ctx context.Context,
	shard ShardID,
	role ClusterRole,
	build func(*pgx.Batch),
	consume func(br pgx.BatchResults, batchLen int) error,
) (retErr error) {
	if build == nil {
		return errors.New("build func is nil")
	}
	if consume == nil {
		return errors.New("consume func is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Lease берётся до build: батч считается in-flight с момента начала
	// построения и до возврата из RunBatch. Это не даёт Shutdown пропустить
	// батч, который уже принят клиентом, но ещё не дошёл до пула.
	// Defer освободит lease и при ошибке, и при панике в build/consume.
	lease, err := c.acquireLease()
	if err != nil {
		return err
	}
	defer lease.Release()

	shardName := c.shardNameOrID(shard)
	shardLabel := shardName
	if shardName != shard.String() {
		shardLabel = fmt.Sprintf("%s (%d)", shardName, shard)
	}

	batch := &pgx.Batch{}
	build(batch)

	ctx, finish := c.startOperation(ctx, OperationInfo{
		Operation: OpBatch,
		ShardID:   shard,
		ShardName: shardName,
		Role:      role,
		BatchSize: batch.Len(),
	})
	defer func() {
		if p := recover(); p != nil {
			finish(fmt.Errorf("panic in batch on shard %s: %v", shardLabel, p))
			panic(p)
		}
		finish(retErr)
	}()

	pool, err := c.wrapPool.GetPool(shard, role)
	if err != nil {
		return fmt.Errorf("get pool for shard %s: %w", shardLabel, err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection for shard %s: %w", shardLabel, err)
	}
	defer conn.Release()

	var tx pgx.Tx
	if c.batchTx {
		tx, err = conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin tx on shard %s: %w", shardLabel, err)
		}
		defer func() {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}()
	}

	var br pgx.BatchResults
	if tx != nil {
		br = tx.SendBatch(ctx, batch)
	} else {
		br = conn.SendBatch(ctx, batch)
	}
	closed := false
	defer func() {
		if !closed {
			_ = br.Close()
		}
	}()

	if err := consume(br, batch.Len()); err != nil {
		return err
	}
	closed = true
	if err := br.Close(); err != nil {
		return fmt.Errorf("batch close on shard %s: %w", shardLabel, err)
	}
	if tx != nil {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit on shard %s: %w", shardLabel, err)
		}
	}
	return nil
}

// Concurrency возвращает максимальное число одновременно обрабатываемых шардов.
func (c *Client) Concurrency() int {
	return c.concurrency
}
