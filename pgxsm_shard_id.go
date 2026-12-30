package pgxsm

import (
	"math"
	"strconv"
)

// ShardID — числовой идентификатор шарда. Значение задаётся явно в ShardSpec
// и не зависит от позиции шарда в Config.Shards.
type ShardID uint

// String возвращает строковое представление ShardID.
func (s ShardID) String() string {
	return strconv.Itoa(int(s))
}

// Int возвращает ShardID как int (для совместимости с существующим кодом).
func (s ShardID) Int() int {
	return int(s)
}

// Int32 возвращает ShardID как int32 (для совместимости с существующим кодом).
// При переполнении возвращается math.MaxInt32.
func (s ShardID) Int32() int32 {
	if s > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(s)
}

// Int64 возвращает ShardID как int64 (для совместимости с существующим кодом).
// При переполнении возвращается math.MaxInt64.
func (s ShardID) Int64() int64 {
	if uint64(s) > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(s)
}

// Uint возвращает ShardID как uint.
func (s ShardID) Uint() uint {
	return uint(s)
}
