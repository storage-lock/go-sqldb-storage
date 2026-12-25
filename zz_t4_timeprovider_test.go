package sqldb_storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// t4FixedTimeProvider 固定时间源，记录调用次数。
type t4FixedTimeProvider struct {
	mu    sync.Mutex
	value time.Time
	calls int64
}

func (x *t4FixedTimeProvider) GetTime(ctx context.Context) (time.Time, error) {
	atomic.AddInt64(&x.calls, 1)
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.value, nil
}

func (x *t4FixedTimeProvider) callCount() int64 { return atomic.LoadInt64(&x.calls) }

// T4：beego/gorm/sqlx/xorm 四个 ORM 封装仓全部经由 NewStorageByDriverName
// 建 Storage，而它们的包装结构体没有地方放 TimeProvider。此前这条分发路径
// 没有任何可选参数入口，导致这些封装永远只能用数据库服务端时钟（sqlite3 则是
// 秒级的本地文件时钟）。这里用真实 sqlite3 文件库验证
// NewStorageByDriverNameWithOptions 的 TimeProvider 真的落到了 Storage.GetTime。
func TestT4_NewStorageByDriverNameWithOptions_TimeProviderPassthrough(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "t4-sqldb.db")
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	// 单个连接，避免内存/文件库跨连接可见性问题
	db.SetMaxOpenConns(1)
	defer db.Close()

	injected := time.Date(2026, 12, 25, 10, 20, 30, 123456789, time.UTC)
	provider := &t4FixedTimeProvider{value: injected}

	cm := storage.NewFixedSqlDBConnectionManager(db)
	s, err := NewStorageByDriverNameWithOptions(context.Background(), DriverNameSqlite3, cm,
		NewSqlDbStorageOptions().SetTimeProvider(provider))
	require.NoError(t, err)
	defer func() {
		if closer, ok := s.(interface{ Close(context.Context) error }); ok {
			_ = closer.Close(context.Background())
		}
	}()

	got, err := s.GetTime(context.Background())
	require.NoError(t, err)
	assert.Equal(t, injected.Unix(), got.Unix(), "GetTime 没有走注入的 TimeProvider")
	assert.Equal(t, int64(1), provider.callCount(), "注入的时间源未被调用")

	// 连续调用都走注入源（不查库、不发 SQL）；若走了数据库分支，秒级结果不会等于注入的纳秒值
	got2, err := s.GetTime(context.Background())
	require.NoError(t, err)
	assert.Equal(t, injected, got2)
	assert.Equal(t, int64(2), provider.callCount())
}

// 不传 options（旧入口）时必须保持历史行为：走数据库自身时间，不 panic。
func TestT4_NewStorageByDriverName_NoOptionsFallsBackToDatabaseTime(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "t4-sqldb-default.db")
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer db.Close()

	cm := storage.NewFixedSqlDBConnectionManager(db)
	s, err := NewStorageByDriverName(DriverNameSqlite3, cm)
	require.NoError(t, err)

	got, err := s.GetTime(context.Background())
	require.NoError(t, err)
	assert.LessOrEqual(t, time.Since(got).Abs(), 2*time.Minute)
}

// 驱动名由 sql.DB 自动识别的入口也必须支持透传（gorm/sqlx/xorm/beego 的
// 兜底路径是 NewStorageBySqlDb，旧实现没有 options 参数）。
func TestT4_NewStorageBySqlDbWithOptions_TimeProviderPassthrough(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "t4-sqldb-bysqldb.db")
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer db.Close()

	injected := time.Date(2026, 12, 25, 11, 22, 33, 444555666, time.UTC)
	provider := &t4FixedTimeProvider{value: injected}
	cm := storage.NewFixedSqlDBConnectionManager(db)

	s, err := NewStorageBySqlDbWithOptions(context.Background(), db, cm,
		NewSqlDbStorageOptions().SetTimeProvider(provider))
	require.NoError(t, err)

	got, err := s.GetTime(context.Background())
	require.NoError(t, err)
	assert.Equal(t, injected, got)
	assert.Equal(t, int64(1), provider.callCount())
}

// options 里 TimeProvider 为 nil 时等价于不注入（避免"传了空 options 就换源"的误解）。
func TestT4_NewStorageByDriverNameWithOptions_NilTimeProvider(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "t4-sqldb-nil.db")
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	defer db.Close()

	cm := storage.NewFixedSqlDBConnectionManager(db)
	s, err := NewStorageByDriverNameWithOptions(context.Background(), DriverNameSqlite3, cm, NewSqlDbStorageOptions())
	require.NoError(t, err)

	got, err := s.GetTime(context.Background())
	require.NoError(t, err)
	assert.LessOrEqual(t, time.Since(got).Abs(), 2*time.Minute)
}
