package pgxsm

import (
	"fmt"
	"sort"
	"strings"
)

// ShardError — ошибка выполнения операции на одном шарде.
//
// ShardID — числовой ID шарда, ShardName — его логическое имя, Role — роль
// кластера (для RoleMaster, включая нулевое значение, роль не добавляется в
// текст ошибки), Err — исходная ошибка операции (может быть обёрнута через
// fmt.Errorf("%w", ...)). Ошибка поддерживает errors.Is и errors.As для Err
// через Unwrap.
type ShardError struct {
	ShardID   ShardID     // числовой ID шарда
	ShardName string      // логическое имя шарда
	Role      ClusterRole // роль кластера, на которой выполнялась операция
	Err       error       // исходная ошибка операции
}

// shardLabel возвращает имя шарда для текста ошибки, а при его отсутствии — ID.
func (e *ShardError) shardLabel() string {
	if e.ShardName != "" {
		return e.ShardName
	}
	return e.ShardID.String()
}

// Error возвращает ошибку в формате "shard <имя>: <ошибка>" для RoleMaster
// и "shard <имя> (<роль>): <ошибка>" для реплик. Для nil-получателя
// возвращает "<nil>", а при пустых ShardID/ShardName — только текст Err.
func (e *ShardError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.ShardName == "" && e.ShardID == 0 {
		return fmt.Sprintf("%v", e.Err)
	}
	if e.Role == RoleMaster {
		return fmt.Sprintf("shard %s: %v", e.shardLabel(), e.Err)
	}
	return fmt.Sprintf("shard %s (%s): %v", e.shardLabel(), e.Role, e.Err)
}

// Unwrap возвращает исходную ошибку шарда.
func (e *ShardError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// MultiShardError — ошибка нескольких шардов, например результата Query,
// ForEachRow, Ping или BatchResults.Err.
//
// Каждый упавший шард представлен отдельным *ShardError. Errs сортируется
// по ID шарда, а при совпадении ID — по имени, роли и тексту ошибки, поэтому
// текст ошибки детерминирован и не зависит от порядка обхода map или
// завершения горутин. Ошибка поддерживает errors.Is и errors.As по всем
// шардам через Unwrap() []error; для доступа к ошибкам по ID или имени шарда
// используйте Shards и ShardsByName.
//
// ClassifyError обходит все шарды и возвращает наиболее консервативную
// категорию. Если нужно повторить только часть шардов, разбирайте ошибки
// пошардово через Shards/ShardsByName или Errs.
type MultiShardError struct {
	Errs []*ShardError // ошибки упавших шардов
}

// Error возвращает ошибки шардов через перевод строки в порядке ID шардов.
func (e *MultiShardError) Error() string {
	if e == nil {
		return "<nil>"
	}
	errs := e.sortedErrs()
	if len(errs) == 0 {
		return ""
	}

	var b strings.Builder
	for i, shardErr := range errs {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(shardErr.Error())
	}
	return b.String()
}

// Unwrap возвращает ошибки шардов для errors.Is и errors.As.
func (e *MultiShardError) Unwrap() []error {
	errs := e.sortedErrs()
	if len(errs) == 0 {
		return nil
	}

	out := make([]error, len(errs))
	for i, shardErr := range errs {
		out[i] = shardErr
	}
	return out
}

// Shards возвращает копию map "ID шарда -> исходная ошибка шарда".
// Успешные шарды в map не попадают. Изменение возвращённой map не влияет
// на MultiShardError.
func (e *MultiShardError) Shards() map[ShardID]error {
	if e == nil {
		return nil
	}
	errs := e.sortedErrs()
	out := make(map[ShardID]error, len(errs))
	for _, shardErr := range errs {
		out[shardErr.ShardID] = shardErr.Err
	}
	return out
}

// ShardsByName возвращает копию map "логическое имя шарда -> исходная ошибка".
// Успешные шарды в map не попадают. Если у ошибки нет имени, ключом
// используется строковое представление ShardID.
func (e *MultiShardError) ShardsByName() map[string]error {
	if e == nil {
		return nil
	}
	errs := e.sortedErrs()
	out := make(map[string]error, len(errs))
	for _, shardErr := range errs {
		out[shardErr.shardLabel()] = shardErr.Err
	}
	return out
}

// sortedErrs возвращает копию Errs без nil-элементов, отсортированную по
// ID шарда, затем по имени, роли и тексту ошибки. Копия нужна, чтобы методы
// MultiShardError не зависели от изменений экспортированного поля Errs
// после возврата ошибки.
func (e *MultiShardError) sortedErrs() []*ShardError {
	if e == nil {
		return nil
	}
	errs := make([]*ShardError, 0, len(e.Errs))
	for _, shardErr := range e.Errs {
		if shardErr == nil || shardErr.Err == nil {
			continue
		}
		errs = append(errs, shardErr)
	}
	sort.Slice(errs, func(i, j int) bool {
		if errs[i].ShardID != errs[j].ShardID {
			return errs[i].ShardID < errs[j].ShardID
		}
		if errs[i].ShardName != errs[j].ShardName {
			return errs[i].ShardName < errs[j].ShardName
		}
		if errs[i].Role != errs[j].Role {
			return errs[i].Role < errs[j].Role
		}
		return errs[i].Err.Error() < errs[j].Err.Error()
	})
	return errs
}

// newShardErrorForRole создаёт ShardError с ролью, пропуская nil-ошибку.
func newShardErrorForRole(shardID ShardID, shardName string, role ClusterRole, err error) *ShardError {
	if err == nil {
		return nil
	}
	if shardName == "" {
		shardName = shardID.String()
	}
	return &ShardError{ShardID: shardID, ShardName: shardName, Role: role, Err: err}
}

// newMultiShardError создаёт *MultiShardError с отсортированными ошибками.
// Если ошибок нет, возвращает nil именно как error, чтобы не получить
// non-nil интерфейс с typed nil внутри.
func newMultiShardError(errs []*ShardError) error {
	sorted := (&MultiShardError{Errs: errs}).sortedErrs()
	if len(sorted) == 0 {
		return nil
	}
	return &MultiShardError{Errs: sorted}
}
