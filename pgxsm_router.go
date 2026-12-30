package pgxsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/cespare/xxhash/v2"
)

// RendezvousHashVersion — версия алгоритма rendezvous-маршрутизации.
// Меняется только вместе с явной миграцией ключей: изменение алгоритма
// меняет владельца ключей и требует переноса данных.
const RendezvousHashVersion = "rendezvous-xxhash-v1"

// Prehasher — ключ, умеющий вычислять prehash для выбора шарда.
type Prehasher interface {
	Prehash() []byte
}

// Router — детерминированный роутер ключей по шардам на основе rendezvous
// hashing (HRW) с xxhash.
//
// Для каждого шарда вычисляется вес hash(prehash(key) || shard.Name), владельцем
// ключа становится шард с максимальным весом. Имена шардов должны быть
// неизменяемыми: переименование меняет владельца ключей.
//
// Router не зависит от пулов и подключений, поэтому его можно использовать
// для расчёта маршрутизации в миграционных и диагностических инструментах.
type Router struct {
	shards []ShardSpec // копия описаний шардов
	ids    []ShardID   // отсортированные ID для детерминированного обхода
	byID   map[ShardID]ShardSpec
}

// NewRouter строит роутер по списку шардов. Проверяет непустоту и
// уникальность ID и имён, но не проверяет DSN: роутеру нужны только ID и Name.
func NewRouter(shards []ShardSpec) (*Router, error) {
	if len(shards) == 0 {
		return nil, errors.New("no shards")
	}

	cp := append([]ShardSpec(nil), shards...)
	ids := make([]ShardID, 0, len(cp))
	byID := make(map[ShardID]ShardSpec, len(cp))
	names := make(map[string]bool, len(cp))
	for i, sh := range cp {
		if sh.Name == "" {
			return nil, fmt.Errorf("shard[%d] name empty", i)
		}
		if names[sh.Name] {
			return nil, fmt.Errorf("duplicate shard name %q", sh.Name)
		}
		names[sh.Name] = true
		if _, ok := byID[sh.ID]; ok {
			return nil, fmt.Errorf("duplicate shard id %d", sh.ID)
		}
		byID[sh.ID] = sh
		ids = append(ids, sh.ID)
	}
	slices.Sort(ids)

	return &Router{
		shards: cp,
		ids:    ids,
		byID:   byID,
	}, nil
}

// Version возвращает версию алгоритма маршрутизации.
func (r *Router) Version() string {
	return RendezvousHashVersion
}

// Shards возвращает копию отсортированного списка ID всех шардов.
func (r *Router) Shards() []ShardID {
	if r == nil {
		return nil
	}
	return append([]ShardID(nil), r.ids...)
}

// ShardForKey возвращает ID шарда-владельца для prehash ключа.
func (r *Router) ShardForKey(prehash []byte) (ShardID, error) {
	if r == nil || len(r.shards) == 0 {
		return 0, errors.New("no shards")
	}

	var (
		bestID    ShardID
		bestName  string
		bestScore uint64
	)
	for i, shard := range r.shards {
		score := rendezvousScore(prehash, shard.Name)
		// При равенстве весов выбираем лексикографически меньшее имя,
		// чтобы результат не зависел от порядка шардов в конфиге.
		if i == 0 || score > bestScore || (score == bestScore && shard.Name < bestName) {
			bestID = shard.ID
			bestName = shard.Name
			bestScore = score
		}
	}
	return bestID, nil
}

// rendezvousScore вычисляет вес шарда для prehash. Вход кодируется с
// length-prefix, чтобы пары (prehash, name) не давали неоднозначную
// конкатенацию.
func rendezvousScore(prehash []byte, shardName string) uint64 {
	h := xxhash.New()
	var lenBuf [8]byte

	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(prehash)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(prehash)

	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(shardName)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.WriteString(shardName)

	return h.Sum64()
}
